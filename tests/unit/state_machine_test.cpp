/**
 * @file state_machine_test.cpp
 * @brief 验证 V4 状态机的 CAS、写去重、进度持久化与批写入失败边界。
 */

#include <gtest/gtest.h>

#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <rocksdb/db.h>

#include "command.pb.h"
#include "statekv/kv/state_machine.h"
#include "support/temp_dir.h"

namespace {

using statekv::ApplyResult;
using statekv::Index;
using statekv::KVStateMachine;
using statekv::Status;
using statekv::test::TempDir;
using statekv::v4::Command;

std::string Encode(const Command& command) {
    std::string bytes;
    if (!command.SerializeToString(&bytes)) {
        throw std::runtime_error("serialize command failed");
    }
    return bytes;
}

Command MakeCommand(Command::Op op, std::string key = {}, std::string value = {},
                    std::string client_id = {}, std::uint64_t request_id = 0,
                    std::uint64_t expected_revision = 0) {
    Command command;
    command.set_format_version(1);
    command.set_op(op);
    command.set_key(std::move(key));
    command.set_value(std::move(value));
    command.set_client_id(std::move(client_id));
    command.set_request_id(request_id);
    command.set_expected_revision(expected_revision);
    return command;
}

std::unique_ptr<KVStateMachine> Open(const std::string& path, std::size_t max_clients = 1024,
                                     std::function<Status()> before_batch_write = {}) {
    KVStateMachine::Options options;
    options.db_path = path;
    options.max_clients = max_clients;
    options.before_batch_write = std::move(before_batch_write);
    auto opened = KVStateMachine::open(std::move(options));
    if (opened.status() != Status::Ok) {
        throw std::runtime_error("open state machine failed");
    }
    return std::move(opened).value();
}

ApplyResult Apply(KVStateMachine& machine, Index index, const Command& command) {
    auto result = machine.apply(index, Encode(command));
    if (result.status() != Status::Ok) {
        throw std::runtime_error("apply returned an internal error");
    }
    return std::move(result).value();
}

void AdvanceWithNoops(KVStateMachine& machine, Index target) {
    while (machine.appliedIndex() < target) {
        const auto next = machine.appliedIndex() + 1;
        ASSERT_EQ(Apply(machine, next, MakeCommand(Command::OP_NOOP)).status, Status::Ok);
    }
}

TEST(StateMachineTest, CheckpointPreservesBoundaryIdentityAndCachedConflict) {
    TempDir dir;
    KVStateMachine::Options options;
    options.db_path = dir.path() + "/source";
    options.cluster_id = "checkpoint-test";
    options.node_id = 2;
    options.max_clients = 2;
    auto opened = KVStateMachine::open(options);
    ASSERT_EQ(opened.status(), Status::Ok);
    auto source = std::move(opened).value();
    const auto conflict = MakeCommand(Command::OP_CAS, "k", "bad", "a", 2, 0);
    const auto update = MakeCommand(Command::OP_PUT, "k", "saved", "b", 1);
    ASSERT_EQ(Apply(*source, 1, MakeCommand(Command::OP_PUT, "k", "first", "a", 1)).status,
              Status::Ok);
    ASSERT_EQ(Apply(*source, 2, conflict).status, Status::Conflict);
    ASSERT_EQ(Apply(*source, 3, update).revision, 3U);
    ASSERT_EQ(source->advanceAppliedIndex(4, 2, "config"), Status::Ok);
    const auto prefix = source->appliedPrefix();
    options.db_path = dir.path() + "/copy";
    ASSERT_EQ(source->createCheckpoint(4, options.db_path), Status::Ok);
    ASSERT_EQ(Apply(*source, 5, MakeCommand(Command::OP_PUT, "k", "later", "b", 2)).revision,
              5U);
    EXPECT_EQ(source->createCheckpoint(5, options.db_path), Status::Unavailable);
    source.reset();

    options.require_existing = true;
    options.node_id = 3;
    ASSERT_EQ(KVStateMachine::open(options).status(), Status::Corruption);
    options.node_id = 2;
    auto restored = KVStateMachine::open(options);
    ASSERT_EQ(restored.status(), Status::Ok);
    auto copy = std::move(restored).value();
    EXPECT_EQ(copy->appliedIndex(), 4U);
    EXPECT_EQ(copy->appliedPrefix(), prefix);
    const auto read = Apply(*copy, 5, MakeCommand(Command::OP_GET, "k"));
    EXPECT_EQ(read.value, "saved");
    EXPECT_EQ(read.revision, 3U);
    // 重算冲突会得到版本 3，缓存必须返回最初的版本 1。
    const auto retry = Apply(*copy, 6, conflict);
    EXPECT_EQ(retry.status, Status::Conflict);
    EXPECT_EQ(retry.revision, 1U);
    EXPECT_EQ(Apply(*copy, 7, update).revision, 3U);
    EXPECT_EQ(Apply(*copy, 8, MakeCommand(Command::OP_PUT, "k", "x", "c", 1)).status,
              Status::Busy);
}

TEST(StateMachineTest, CheckpointRejectsInvalidBoundaryAndPathWithoutAdvancing) {
    TempDir dir;
    auto machine = Open(dir.path() + "/source");
    const auto path = dir.path() + "/copy";
    EXPECT_EQ(machine->createCheckpoint(0, path), Status::InvalidRequest);
    AdvanceWithNoops(*machine, 2);
    const auto prefix = machine->appliedPrefix();
    EXPECT_EQ(machine->createCheckpoint(1, path), Status::Conflict);
    EXPECT_EQ(machine->createCheckpoint(3, path), Status::Conflict);
    EXPECT_EQ(machine->createCheckpoint(2, ""), Status::InvalidRequest);
    EXPECT_EQ(machine->createCheckpoint(2, "relative"), Status::InvalidRequest);
    EXPECT_EQ(machine->createCheckpoint(2, path + char(0) + "suffix"), Status::InvalidRequest);
    EXPECT_EQ(machine->createCheckpoint(2, path + "/missing"), Status::Unavailable);
    EXPECT_FALSE(std::filesystem::exists(path));
    EXPECT_EQ(machine->appliedIndex(), 2U);
    EXPECT_EQ(machine->appliedPrefix(), prefix);
    ASSERT_EQ(machine->advanceAppliedIndex(3, 1, "config"), Status::Ok);
    EXPECT_EQ(machine->createCheckpoint(3, path), Status::Ok);
}

TEST(StateMachineTest, Section63SequenceAndRetrySemantics) {
    TempDir dir;
    auto machine = Open(dir.path());
    AdvanceWithNoops(*machine, 40);

    auto result = Apply(*machine, 41, MakeCommand(Command::OP_PUT, "A", "x", "c", 1));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.revision, 41U);

    result = Apply(*machine, 42, MakeCommand(Command::OP_GET, "A"));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.value, "x");
    EXPECT_EQ(result.revision, 41U);

    result = Apply(*machine, 43, MakeCommand(Command::OP_CAS, "A", "y", "c", 2, 41));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.revision, 43U);

    machine.reset();
    machine = Open(dir.path());
    ASSERT_EQ(machine->appliedIndex(), 43U);

    // 同一业务请求重试命中摘要缓存，版本不随重复日志增长。
    result = Apply(*machine, 44, MakeCommand(Command::OP_CAS, "A", "y", "c", 2, 41));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.revision, 43U);
    EXPECT_EQ(machine->appliedIndex(), 44U);

    result = Apply(*machine, 45, MakeCommand(Command::OP_CAS, "A", "z", "c", 3, 41));
    ASSERT_EQ(result.status, Status::Conflict);
    EXPECT_EQ(result.revision, 43U);

    // 小于 lastRequestId 的旧请求不重新执行，也不覆盖最近一次结果。
    result = Apply(*machine, 46, MakeCommand(Command::OP_CAS, "A", "y", "c", 2, 41));
    ASSERT_EQ(result.status, Status::StaleRequest);
    EXPECT_EQ(result.revision, 0U);

    // 最近一次请求的重试返回缓存的冲突结果，而不是按当前版本重新判定。
    result = Apply(*machine, 47, MakeCommand(Command::OP_CAS, "A", "z", "c", 3, 41));
    ASSERT_EQ(result.status, Status::Conflict);
    EXPECT_EQ(result.revision, 43U);

    result = Apply(*machine, 48, MakeCommand(Command::OP_GET, "A"));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.value, "y");
    EXPECT_EQ(result.revision, 43U);
    EXPECT_EQ(machine->appliedIndex(), 48U);
}

TEST(StateMachineTest, DedupRejectsSequenceViolations) {
    TempDir dir;
    auto machine = Open(dir.path());

    auto result = Apply(*machine, 1, MakeCommand(Command::OP_PUT, "k", "v1", "c", 1));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.revision, 1U);

    result = Apply(*machine, 2, MakeCommand(Command::OP_PUT, "k", "other", "c", 1));
    ASSERT_EQ(result.status, Status::InvalidRequest);
    EXPECT_EQ(result.revision, 0U);

    result = Apply(*machine, 3, MakeCommand(Command::OP_PUT, "k", "v3", "c", 3));
    ASSERT_EQ(result.status, Status::InvalidRequest);

    result = Apply(*machine, 4, MakeCommand(Command::OP_PUT, "k", "v4", "c", 2));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.revision, 4U);

    result = Apply(*machine, 5, MakeCommand(Command::OP_PUT, "k", "v1", "c", 1));
    ASSERT_EQ(result.status, Status::StaleRequest);

    // 新 client 必须从 1 开始；跳号请求不能注册该 client。
    result = Apply(*machine, 6, MakeCommand(Command::OP_PUT, "k", "x", "d", 2));
    ASSERT_EQ(result.status, Status::InvalidRequest);
    result = Apply(*machine, 7, MakeCommand(Command::OP_PUT, "k", "x", "d", 1));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.revision, 7U);

    result = Apply(*machine, 8, MakeCommand(Command::OP_PUT, "k", "changed", "d", 1));
    ASSERT_EQ(result.status, Status::InvalidRequest);

    auto get = Apply(*machine, 9, MakeCommand(Command::OP_GET, "k"));
    ASSERT_EQ(get.status, Status::Ok);
    EXPECT_EQ(get.value, "x");
    EXPECT_EQ(get.revision, 7U);
    EXPECT_EQ(machine->appliedIndex(), 9U);
}

TEST(StateMachineTest, RestartRestoresValueDedupAndProgress) {
    TempDir dir;
    auto machine = Open(dir.path());

    ASSERT_EQ(Apply(*machine, 1, MakeCommand(Command::OP_PUT, "k", "v1", "c", 1)).status,
              Status::Ok);
    ASSERT_EQ(Apply(*machine, 2, MakeCommand(Command::OP_CAS, "k", "v2", "c", 2, 1)).status,
              Status::Ok);

    machine.reset();
    machine = Open(dir.path());

    EXPECT_EQ(machine->appliedIndex(), 2U);
    auto get = Apply(*machine, 3, MakeCommand(Command::OP_GET, "k"));
    ASSERT_EQ(get.status, Status::Ok);
    EXPECT_EQ(get.value, "v2");
    EXPECT_EQ(get.revision, 2U);

    // 去重记录随数据库恢复，原请求仍返回首次成功时的版本。
    auto retry = Apply(*machine, 4, MakeCommand(Command::OP_CAS, "k", "v2", "c", 2, 1));
    ASSERT_EQ(retry.status, Status::Ok);
    EXPECT_EQ(retry.revision, 2U);
    EXPECT_EQ(machine->appliedIndex(), 4U);

    auto stale = Apply(*machine, 5, MakeCommand(Command::OP_CAS, "k", "v2", "c", 1, 1));
    ASSERT_EQ(stale.status, Status::StaleRequest);

    auto fresh = Apply(*machine, 6, MakeCommand(Command::OP_PUT, "n", "v", "d", 1));
    ASSERT_EQ(fresh.status, Status::Ok);
    EXPECT_EQ(fresh.revision, 6U);
}

TEST(StateMachineTest, CasDeleteAndRevisionSemantics) {
    TempDir dir;
    auto machine = Open(dir.path());

    auto result = Apply(*machine, 1, MakeCommand(Command::OP_CAS, "k", "a", "c", 1, 0));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.revision, 1U);

    result = Apply(*machine, 2, MakeCommand(Command::OP_GET, "k"));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.value, "a");
    EXPECT_EQ(result.revision, 1U);

    result = Apply(*machine, 3, MakeCommand(Command::OP_CAS, "k", "b", "c", 2, 5));
    ASSERT_EQ(result.status, Status::Conflict);
    EXPECT_EQ(result.revision, 1U);

    result = Apply(*machine, 4, MakeCommand(Command::OP_CAS, "k", "b", "c", 3, 1));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.revision, 4U);

    result = Apply(*machine, 5, MakeCommand(Command::OP_GET, "k"));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.value, "b");
    EXPECT_EQ(result.revision, 4U);

    result = Apply(*machine, 6, MakeCommand(Command::OP_CAS, "k", "c", "c", 4, 1));
    ASSERT_EQ(result.status, Status::Conflict);
    EXPECT_EQ(result.revision, 4U);

    result = Apply(*machine, 7, MakeCommand(Command::OP_PUT, "k", "c", "c", 5));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.revision, 7U);

    result = Apply(*machine, 8, MakeCommand(Command::OP_DELETE, "k", "", "c", 6));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.revision, 8U);

    result = Apply(*machine, 9, MakeCommand(Command::OP_GET, "k"));
    ASSERT_EQ(result.status, Status::NotFound);
    EXPECT_EQ(result.revision, 0U);

    result = Apply(*machine, 10, MakeCommand(Command::OP_DELETE, "k", "", "c", 7));
    ASSERT_EQ(result.status, Status::NotFound);

    result = Apply(*machine, 11, MakeCommand(Command::OP_CAS, "k", "d", "d", 1, 0));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.revision, 11U);

    result = Apply(*machine, 12, MakeCommand(Command::OP_PUT, "e", "", "d", 2));
    ASSERT_EQ(result.status, Status::Ok);
    result = Apply(*machine, 13, MakeCommand(Command::OP_GET, "e"));
    ASSERT_EQ(result.status, Status::Ok);
    EXPECT_EQ(result.value, "");
    EXPECT_EQ(result.revision, 12U);
}

TEST(StateMachineTest, GetDoesNotWriteDedupRecord) {
    TempDir dir;
    auto machine = Open(dir.path());

    // Get 不进入去重表；即使命令携带 client 字段，也不能影响后续写序号。
    auto get = Apply(*machine, 1, MakeCommand(Command::OP_GET, "k", "", "c", 100));
    ASSERT_EQ(get.status, Status::NotFound);

    auto put = Apply(*machine, 2, MakeCommand(Command::OP_PUT, "k", "v", "c", 1));
    ASSERT_EQ(put.status, Status::Ok);
    EXPECT_EQ(put.revision, 2U);
}

TEST(StateMachineTest, MalformedOrOutOfOrderCommandsDoNotAdvance) {
    TempDir dir;
    auto machine = Open(dir.path());

    auto skipped = machine->apply(2, Encode(MakeCommand(Command::OP_PUT, "k", "v", "c", 1)));
    EXPECT_EQ(skipped.status(), Status::Corruption);
    EXPECT_EQ(machine->appliedIndex(), 0U);

    auto malformed = machine->apply(1, "not-a-command");
    EXPECT_EQ(malformed.status(), Status::Corruption);

    auto command = MakeCommand(Command::OP_PUT, "k", "v", "c", 1);
    command.set_format_version(2);
    EXPECT_EQ(machine->apply(1, Encode(command)).status(), Status::Corruption);

    command = MakeCommand(Command::OP_UNSPECIFIED, "k", "v", "c", 1);
    EXPECT_EQ(machine->apply(1, Encode(command)).status(), Status::Corruption);

    command = MakeCommand(Command::OP_PUT, "", "v", "c", 1);
    EXPECT_EQ(machine->apply(1, Encode(command)).status(), Status::Corruption);

    command = MakeCommand(Command::OP_PUT, "k", "v", "", 1);
    EXPECT_EQ(machine->apply(1, Encode(command)).status(), Status::Corruption);

    command = MakeCommand(Command::OP_PUT, "k", "v", "c", 0);
    EXPECT_EQ(machine->apply(1, Encode(command)).status(), Status::Corruption);

    EXPECT_EQ(machine->apply(0, Encode(MakeCommand(Command::OP_GET, "k"))).status(),
              Status::Corruption);
    EXPECT_EQ(machine->appliedIndex(), 0U);

    ASSERT_EQ(Apply(*machine, 1, MakeCommand(Command::OP_PUT, "k", "v", "c", 1)).status,
              Status::Ok);
    EXPECT_EQ(machine->appliedIndex(), 1U);

    auto duplicate = machine->apply(1, Encode(MakeCommand(Command::OP_PUT, "k", "v2", "c", 2)));
    EXPECT_EQ(duplicate.status(), Status::Corruption);
    auto gap = machine->apply(3, Encode(MakeCommand(Command::OP_PUT, "k", "v3", "c", 2)));
    EXPECT_EQ(gap.status(), Status::Corruption);
    EXPECT_EQ(machine->appliedIndex(), 1U);
}

TEST(StateMachineTest, BatchWriteFailureLeavesStateUnchanged) {
    TempDir dir;
    bool fail = false;
    auto machine = Open(dir.path(), 1024, [&fail] {
        return fail ? Status::Unavailable : Status::Ok;
    });

    ASSERT_EQ(Apply(*machine, 1, MakeCommand(Command::OP_PUT, "k", "v1", "c", 1)).status,
              Status::Ok);

    fail = true;
    auto failed = machine->apply(2, Encode(MakeCommand(Command::OP_PUT, "k", "v2", "c", 2)));
    ASSERT_EQ(failed.status(), Status::Unavailable);
    EXPECT_EQ(machine->appliedIndex(), 1U);

    fail = false;
    auto get = Apply(*machine, 2, MakeCommand(Command::OP_GET, "k"));
    ASSERT_EQ(get.status, Status::Ok);
    EXPECT_EQ(get.value, "v1");
    EXPECT_EQ(get.revision, 1U);

    // 失败批次没有推进进度和去重，原索引与请求号可以重新提交。
    auto retried = Apply(*machine, 3, MakeCommand(Command::OP_PUT, "k", "v2", "c", 2));
    ASSERT_EQ(retried.status, Status::Ok);
    EXPECT_EQ(retried.revision, 3U);
    get = Apply(*machine, 4, MakeCommand(Command::OP_GET, "k"));
    ASSERT_EQ(get.status, Status::Ok);
    EXPECT_EQ(get.value, "v2");
    EXPECT_EQ(get.revision, 3U);
}

TEST(StateMachineTest, ClientCapacityRejectsNewClients) {
    TempDir dir;
    auto machine = Open(dir.path(), 2);

    ASSERT_EQ(Apply(*machine, 1, MakeCommand(Command::OP_PUT, "ka", "a", "a", 1)).status,
              Status::Ok);
    ASSERT_EQ(Apply(*machine, 2, MakeCommand(Command::OP_PUT, "kb", "b", "b", 1)).status,
              Status::Ok);

    auto rejected = Apply(*machine, 3, MakeCommand(Command::OP_PUT, "kc", "c", "c", 1));
    ASSERT_EQ(rejected.status, Status::Busy);
    auto absent = Apply(*machine, 4, MakeCommand(Command::OP_GET, "kc"));
    ASSERT_EQ(absent.status, Status::NotFound);

    // 已注册 client 不受容量限制影响。
    auto existing = Apply(*machine, 5, MakeCommand(Command::OP_PUT, "ka", "a2", "a", 2));
    ASSERT_EQ(existing.status, Status::Ok);
    EXPECT_EQ(existing.revision, 5U);

    machine.reset();
    machine = Open(dir.path(), 2);

    // client 计数随数据库恢复。
    auto after_restart = Apply(*machine, 6, MakeCommand(Command::OP_PUT, "kd", "d", "d", 1));
    ASSERT_EQ(after_restart.status, Status::Busy);

    auto cached = Apply(*machine, 7, MakeCommand(Command::OP_PUT, "ka", "a2", "a", 2));
    ASSERT_EQ(cached.status, Status::Ok);
    EXPECT_EQ(cached.revision, 5U);
}

TEST(StateMachineTest, OpenRejectsMissingMetadataWhenDataExists) {
    TempDir dir;
    rocksdb::Options options;
    options.create_if_missing = true;
    std::unique_ptr<rocksdb::DB> raw;
    ASSERT_TRUE(rocksdb::DB::Open(options, dir.path(), &raw).ok());
    ASSERT_TRUE(raw->Put(rocksdb::WriteOptions(), "stray", "value").ok());
    raw.reset();

    KVStateMachine::Options state_options;
    state_options.db_path = dir.path();
    auto opened = KVStateMachine::open(std::move(state_options));
    EXPECT_EQ(opened.status(), Status::Corruption);
}

TEST(StateMachineTest, RejectsOversizedFieldsBeforeApplying) {
    TempDir dir;
    auto machine = Open(dir.path());
    for (const auto& cmd : {MakeCommand(Command::OP_GET, std::string(257, 'k')),
                            MakeCommand(Command::OP_PUT, "k", std::string(65537, 'v'), "c", 1),
                            MakeCommand(Command::OP_DELETE, "k", "", std::string(129, 'c'), 1)}) {
        EXPECT_EQ(machine->apply(1, Encode(cmd)).status(), Status::Corruption);
    }
    EXPECT_EQ(machine->appliedIndex(), 0U);
}

TEST(StateMachineTest, PartialBatchNeverReachesDatabase) {
    // 分别在业务数据、去重记录、元数据加入批次时耗尽空间。
    for (const auto limit : {13U, 40U, 100U}) {
        SCOPED_TRACE(limit);
        TempDir dir;
        KVStateMachine::Options options;
        options.db_path = dir.path();
        options.batch_byte_limit = limit;
        bool reached_write = false;
        options.before_batch_write = [&] {
            reached_write = true;
            return Status::Ok;
        };
        auto opened = KVStateMachine::open(std::move(options));
        ASSERT_EQ(opened.status(), Status::Ok);
        auto machine = std::move(opened).value();
        auto cmd = MakeCommand(Command::OP_PUT, "k", "v", "c", 1);
        EXPECT_EQ(machine->apply(1, Encode(cmd)).status(), Status::Unavailable);
        EXPECT_FALSE(reached_write);
        EXPECT_EQ(machine->appliedIndex(), 0U);
        machine.reset();
        machine = Open(dir.path());
        EXPECT_EQ(machine->appliedIndex(), 0U);
        EXPECT_EQ(Apply(*machine, 1, MakeCommand(Command::OP_GET, "k")).status, Status::NotFound);
        EXPECT_EQ(Apply(*machine, 2, cmd).revision, 2U);
    }
}

TEST(StateMachineTest, AdvanceAppliedIndexForConfigEntries) {
    TempDir dir;
    auto machine = Open(dir.path());

    ASSERT_EQ(machine->advanceAppliedIndex(1), Status::Ok);
    EXPECT_EQ(machine->appliedIndex(), 1U);
    auto put = Apply(*machine, 2, MakeCommand(Command::OP_PUT, "k", "v", "c", 1));
    ASSERT_EQ(put.status, Status::Ok);
    EXPECT_EQ(put.revision, 2U);

    EXPECT_EQ(machine->advanceAppliedIndex(4), Status::Corruption);
    ASSERT_EQ(machine->advanceAppliedIndex(3), Status::Ok);
    EXPECT_EQ(machine->appliedIndex(), 3U);

    machine.reset();
    machine = Open(dir.path());
    EXPECT_EQ(machine->appliedIndex(), 3U);
    auto get = Apply(*machine, 4, MakeCommand(Command::OP_GET, "k"));
    ASSERT_EQ(get.status, Status::Ok);
    EXPECT_EQ(get.value, "v");
    EXPECT_EQ(get.revision, 2U);
}

TEST(StateMachineTest, PrefixTracksEarlierCommandsAndSurvivesFailedBatch) {
    TempDir a, b;
    auto left = Open(a.path());
    auto right = Open(b.path());
    for (auto* machine : {left.get(), right.get()}) {
        ASSERT_EQ(machine->advanceAppliedIndex(1, 1, "config"), Status::Ok);
        auto cmd = MakeCommand(Command::OP_PUT, "k", machine == left.get() ? "A" : "B", "c", 1);
        ASSERT_EQ(machine->apply(2, Encode(cmd), 2).status(), Status::Ok);
        ASSERT_EQ(machine->apply(3, Encode(MakeCommand(Command::OP_GET, "k")), 2).status(),
                  Status::Ok);
    }
    const auto prefix = left->appliedPrefix();
    EXPECT_NE(prefix, right->appliedPrefix());
    left.reset();
    left = Open(a.path(), 1024, [] { return Status::Unavailable; });
    EXPECT_EQ(left->appliedPrefix(), prefix);
    EXPECT_EQ(left->advanceAppliedIndex(4, 3, "next"), Status::Unavailable);
    EXPECT_EQ(left->appliedPrefix(), prefix);
    left.reset();
    left = Open(a.path());
    EXPECT_EQ(left->appliedIndex(), 3U);
    EXPECT_EQ(left->appliedPrefix(), prefix);
}

TEST(StateMachineTest, RejectsLegacyMetadata) {
    TempDir dir;
    rocksdb::Options options;
    options.create_if_missing = true;
    std::unique_ptr<rocksdb::DB> db;
    ASSERT_TRUE(rocksdb::DB::Open(options, dir.path(), &db).ok());
    std::string legacy(17, 0);
    for (char version : {1, 2}) {
        legacy[0] = version;
        ASSERT_TRUE(db->Put({}, std::string(1, 0), legacy).ok());
        db.reset();
        KVStateMachine::Options state;
        state.db_path = dir.path();
        EXPECT_EQ(KVStateMachine::open(state).status(), Status::Corruption);
        ASSERT_TRUE(rocksdb::DB::Open(options, dir.path(), &db).ok());
        std::string stored;
        ASSERT_TRUE(db->Get({}, std::string(1, 0), &stored).ok());
        EXPECT_EQ(stored, legacy);
    }
}


TEST(StateMachineBatch, MatchesSequentialAndRestarts) {
    TempDir dir;
    auto single = Open(dir.path() + "/single", 1);
    int writes = 0;
    auto grouped = Open(dir.path() + "/group", 1, [&] { ++writes; return Status::Ok; });
    const auto put = MakeCommand(Command::OP_PUT, "k", "a", "c", 1);
    const auto conflict = MakeCommand(Command::OP_CAS, "k", "b", "c", 2, 9);
    std::vector<Command> commands{
        put, put, MakeCommand(Command::OP_GET, "k"), conflict, conflict,
        MakeCommand(Command::OP_CAS, "k", "b", "c", 3, 1),
        MakeCommand(Command::OP_GET, "k"), MakeCommand(Command::OP_DELETE, "k", "", "c", 4),
        MakeCommand(Command::OP_GET, "k"), MakeCommand(Command::OP_PUT, "k", "x", "d", 1),
        put, MakeCommand(Command::OP_CAS, "k", "z", "c", 5, 0),
        MakeCommand(Command::OP_GET, "k"), MakeCommand(Command::OP_PUT, "k", "y", "c", 6),
        MakeCommand(Command::OP_GET, "k"), MakeCommand(Command::OP_CAS, "k", "x", "c", 7, 14)};
    ASSERT_EQ(commands.size(), 16U);
    std::vector<KVStateMachine::Committed> batch;
    std::vector<ApplyResult> expected;
    for (const auto& command : commands) {
        const auto index = batch.size() + 1;
        batch.push_back({index, index < 5 ? 1U : 2U, Encode(command)});
        expected.push_back(std::move(single->apply(index, batch.back().bytes, batch.back().term)).value());
    }
    auto results = grouped->applyBatch(batch);
    ASSERT_EQ(results.status(), Status::Ok);
    ASSERT_EQ(writes, 1);
    ASSERT_EQ(results.value().size(), batch.size());
    for (size_t i = 0; i < batch.size(); ++i) {
        EXPECT_EQ(results.value()[i].status, expected[i].status);
        EXPECT_EQ(results.value()[i].value, expected[i].value);
        EXPECT_EQ(results.value()[i].revision, expected[i].revision);
    }
    grouped.reset();
    grouped = Open(dir.path() + "/group", 1);
    EXPECT_EQ(grouped->appliedPrefix(), single->appliedPrefix());
    EXPECT_EQ(grouped->appliedIndex(), 16U);
    EXPECT_EQ(Apply(*grouped, 17, commands.back()).revision, 16U);
    EXPECT_EQ(Apply(*grouped, 18, MakeCommand(Command::OP_GET, "k")).value, "x");
}

TEST(StateMachineBatch, RejectsEntireBatchBeforePublishing) {
    TempDir dir;
    auto machine = Open(dir.path() + "/db", 1, [] { return Status::Unavailable; });
    const auto put = Encode(MakeCommand(Command::OP_PUT, "k", "a", "c", 1));
    EXPECT_EQ(machine->applyBatch({}).status(), Status::InvalidRequest);
    EXPECT_EQ(machine->applyBatch({{1, 1, put}, {3, 1, put}}).status(), Status::Corruption);
    EXPECT_EQ(machine->applyBatch({{1, 1, put}, {2, 1, "bad"}}).status(), Status::Corruption);
    EXPECT_EQ(machine->applyBatch({{1, 1, put}, {2, 1, put}}).status(), Status::Unavailable);
    EXPECT_EQ(machine->appliedIndex(), 0U);
    machine.reset();
    machine = Open(dir.path() + "/db", 1);
    EXPECT_EQ(machine->appliedIndex(), 0U);
    EXPECT_EQ(Apply(*machine, 1, MakeCommand(Command::OP_GET, "k")).status, Status::NotFound);
    EXPECT_EQ(Apply(*machine, 2, MakeCommand(Command::OP_PUT, "k", "x", "d", 1)).status, Status::Ok);
}

TEST(StateMachineBatch, EnforcesBoundsAndByteLimit) {
    TempDir dir;
    KVStateMachine::Options options;
    options.db_path = dir.path() + "/db";
    options.batch_byte_limit = 1;
    auto db = std::move(KVStateMachine::open(options)).value();
    const auto put = Encode(MakeCommand(Command::OP_PUT, "k", "v", "c", 1));
    const std::vector<KVStateMachine::Committed> oversized(
        KVStateMachine::kMaxApplyBatch + 1, {1, 1, put});
    EXPECT_EQ(db->applyBatch(oversized).status(), Status::InvalidRequest);
    EXPECT_EQ(db->applyBatch({{1, 1, put}}).status(), Status::Unavailable);
    EXPECT_EQ(db->appliedIndex(), 0U);
}

TEST(StateMachineRead, ReadsOneAppliedBoundaryWithoutWriting) {
    TempDir dir;
    unsigned writes = 0;
    auto db = Open(dir.path() + "/db", 1, [&] {
        ++writes;
        return Status::Ok;
    });
    const std::string binary_key("k\0b", 3);
    const auto put = Encode(MakeCommand(Command::OP_PUT, binary_key, "value", "c", 1));
    const auto remove = Encode(MakeCommand(Command::OP_DELETE, "old", "", "c", 3));
    const auto old = Encode(MakeCommand(Command::OP_PUT, "old", "old-value", "c", 2));
    EXPECT_EQ(db->readApplied(1, {binary_key}).status(), Status::Busy);
    ASSERT_EQ(db->applyBatch({{1, 1, put}, {2, 1, old}, {3, 1, remove}}).status(), Status::Ok);
    const auto prefix = db->appliedPrefix();
    const auto read = db->readApplied(2, {binary_key, "old", binary_key});
    ASSERT_EQ(read.status(), Status::Ok);
    EXPECT_EQ(read.value().applied_index, 3U);
    const auto& values = read.value().results;
    ASSERT_EQ(values.size(), 3U);
    EXPECT_EQ(values[0].status, Status::Ok);
    EXPECT_EQ(values[0].value, "value");
    EXPECT_EQ(values[0].revision, 1U);
    EXPECT_EQ(values[1].status, Status::NotFound);
    EXPECT_EQ(values[1].revision, 0U);
    EXPECT_EQ(values[2].value, "value");
    EXPECT_EQ(values[2].revision, 1U);
    EXPECT_EQ(db->readApplied(4, {binary_key}).status(), Status::Busy);
    EXPECT_EQ(db->readApplied(0, {binary_key}).status(), Status::InvalidRequest);
    EXPECT_EQ(db->readApplied(3, {}).status(), Status::InvalidRequest);
    EXPECT_EQ(db->readApplied(3, {binary_key, ""}).status(), Status::InvalidRequest);
    EXPECT_EQ(db->readApplied(3, {std::string(257, 'x')}).status(), Status::InvalidRequest);
    const std::vector<std::string_view> too_many(KVStateMachine::kMaxReadBatch + 1, binary_key);
    EXPECT_EQ(db->readApplied(3, too_many).status(), Status::InvalidRequest);
    EXPECT_EQ(db->appliedIndex(), 3U);
    EXPECT_EQ(db->appliedPrefix(), prefix);
    EXPECT_EQ(writes, 1U);
}

TEST(StateMachineRead, UsesActivatedCheckpointAndKeepsPreviousResults) {
    TempDir dir;
    auto live = Open(dir.path() + "/live");
    auto source = Open(dir.path() + "/source");
    const auto first = MakeCommand(Command::OP_PUT, "k", "before", "c", 1);
    ASSERT_EQ(Apply(*live, 1, first).status, Status::Ok);
    ASSERT_EQ(Apply(*source, 1, first).status, Status::Ok);
    ASSERT_EQ(Apply(*source, 2, MakeCommand(Command::OP_PUT, "k", "after", "c", 2)).status,
              Status::Ok);
    const auto before = live->readApplied(1, {"k"});
    ASSERT_EQ(before.status(), Status::Ok);
    KVStateMachine::Options incoming;
    incoming.db_path = dir.path() + "/incoming";
    const auto prefix = source->appliedPrefix();
    ASSERT_EQ(source->createCheckpoint(2, incoming.db_path), Status::Ok);
    EXPECT_EQ(live->readApplied(2, {"k"}).status(), Status::Busy);
    ASSERT_EQ(live->activateCheckpoint(incoming, 2, prefix), Status::Ok);
    const auto after = live->readApplied(2, {"k"});
    ASSERT_EQ(after.status(), Status::Ok);
    EXPECT_EQ(after.value().applied_index, 2U);
    EXPECT_EQ(after.value().results.at(0).value, "after");
    EXPECT_EQ(after.value().results.at(0).revision, 2U);
    EXPECT_EQ(before.value().results.at(0).value, "before");
    EXPECT_EQ(before.value().results.at(0).revision, 1U);
}

TEST(StateMachineRead, LegacyNoopPreservesProgressAcrossRestart) {
    TempDir dir;
    auto db = Open(dir.path());
    const auto put = Encode(MakeCommand(Command::OP_PUT, "k", "before", "c", 1));
    // 旧版 NOOP 的字段 8 包含两个长度前缀编码的键。
    const auto legacy = Encode(MakeCommand(Command::OP_NOOP)) + "\x42\x01k\x42\x01x";
    ASSERT_EQ(db->applyBatch({{1, 1, put}, {2, 1, legacy}}).status(), Status::Ok);
    db.reset();
    db = Open(dir.path());
    ASSERT_EQ(db->appliedIndex(), 2U);
    const auto after = db->readApplied(2, {"k", "x"});
    ASSERT_EQ(after.status(), Status::Ok);
    EXPECT_EQ(after.value().results.at(0).value, "before");
    EXPECT_EQ(after.value().results.at(0).revision, 1U);
    EXPECT_EQ(after.value().results.at(1).status, Status::NotFound);
}

}  // namespace
