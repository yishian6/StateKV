#include "raft/snapshot_install.h"
#include <cstring>
#include "raft/snapshot_source.h"
#include <thread>
#include <future>
#include "raft/snapshot_worker.h"
#include "command.pb.h"
#include "statekv/common/crc32c.h"
#include <random>
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>

#include "raft/snapshot_store.h"
#include "support/temp_dir.h"

namespace {
using namespace statekv;
namespace fs = std::filesystem;

TEST(SnapshotWorkerTest, OneOutstandingTaskAndDrainBeforeStop) {
    std::promise<void> entered, release;
    auto gate = release.get_future();
    std::atomic<bool> completed{false};
    SnapshotWorker worker;
    ASSERT_TRUE(worker.submit([&] {
        entered.set_value();
        gate.wait();
        completed = true;
    }));
    entered.get_future().wait();
    EXPECT_TRUE(worker.busy());
    EXPECT_FALSE(worker.submit([] {}));
    release.set_value();
    worker.stop();
    EXPECT_TRUE(completed);
    EXPECT_FALSE(worker.busy());
    EXPECT_FALSE(worker.submit([] {}));
}

TEST(SnapshotStoreTest, BackgroundPublicationRetainsCapturedProgressAndClientCount) {
    test::TempDir root;
    KVStateMachine::Options opts;
    opts.db_path = root.path() + "/live";
    opts.cluster_id = "local";
    opts.node_id = 2;
    auto opened = KVStateMachine::open(opts);
    ASSERT_EQ(opened.status(), Status::Ok);
    auto& machine = *opened.value();
    SnapshotStore store(root.path(), "local", 2, machine);
    ASSERT_EQ(machine.advanceAppliedIndex(1, 1, "cfg"), Status::Ok);
    ASSERT_EQ(store.publish({1, 1, 1, "cfg", machine.appliedPrefix()}), Status::Ok);
    ASSERT_EQ(machine.advanceAppliedIndex(2, 2, "next"), Status::Ok);
    const auto prefix = machine.appliedPrefix();
    auto frozen = store.capture({2, 2, 2, "next", prefix});
    ASSERT_EQ(frozen.status(), Status::Ok);
    SnapshotWorker worker;
    std::promise<Status> finished;
    ASSERT_TRUE(worker.submit([&] {
        SnapshotTimings timings;
        auto sender = SnapshotStream::finishSender(store, frozen.value(), timings);
        finished.set_value(sender.status());
    }));
    v4::Command cmd;
    cmd.set_format_version(1);
    cmd.set_op(v4::Command::OP_PUT);
    cmd.set_key("after");
    cmd.set_client_id("new-client");
    cmd.set_request_id(1);
    EXPECT_EQ(machine.apply(3, cmd.SerializeAsString(), 2).status(), Status::Ok);
    worker.stop();
    EXPECT_EQ(finished.get_future().get(), Status::Ok);
    auto published = store.loadLatest();
    ASSERT_EQ(published.status(), Status::Ok);
    EXPECT_EQ(published.value().index, 2U);
    EXPECT_EQ(published.value().prefix, prefix);
    EXPECT_EQ(machine.appliedIndex(), 3U);
}

TEST(SnapshotStoreTest, StartupRefusesReplacedOrMissingManifestAfterWalScan) {
    test::TempDir root;
    KVStateMachine::Options opts;
    opts.db_path = root.path() + "/live";
    opts.cluster_id = "local";
    opts.node_id = 2;
    auto opened = KVStateMachine::open(opts);
    ASSERT_EQ(opened.status(), Status::Ok);
    auto& machine = *opened.value();
    SnapshotStore store(root.path(), opts.cluster_id, opts.node_id, machine);
    std::unique_ptr<SnapshotStream> sender;
    EXPECT_EQ(SnapshotStream::restore(store, sender).status(), Status::NotFound);
    EXPECT_FALSE(sender);
    ASSERT_EQ(machine.advanceAppliedIndex(1, 1, "cfg"), Status::Ok);
    ASSERT_EQ(store.publish({1, 1, 1, "cfg", machine.appliedPrefix()}), Status::Ok);
    const auto boundary = SnapshotStream::restore(store, sender);
    ASSERT_EQ(boundary.status(), Status::Ok);
    ASSERT_TRUE(sender);
    EXPECT_EQ(boundary.value().index, 1U);
    EXPECT_EQ(boundary.value().prefix, machine.appliedPrefix());
    EXPECT_EQ(sender->confirmCurrent(store), Status::Ok);

    // 模拟 WAL 扫描期间替换成另一份合法清单，单独检查 CRC 无法发现这种变化。
    ASSERT_EQ(machine.advanceAppliedIndex(2, 2, "next"), Status::Ok);
    ASSERT_EQ(store.publish({2, 2, 2, "next", machine.appliedPrefix()}), Status::Ok);
    EXPECT_EQ(sender->confirmCurrent(store), Status::Corruption);
    ASSERT_TRUE(fs::remove(fs::path(root.path()) / "snapshots/MANIFEST"));
    EXPECT_EQ(sender->confirmCurrent(store), Status::Corruption);
}

TEST(SnapshotStoreTest, PublishesOnlyCompleteGenerations) {
    test::TempDir root;
    KVStateMachine::Options opts;
    opts.db_path = root.path() + "/live";
    opts.cluster_id = "local";
    opts.node_id = 2;
    auto opened = KVStateMachine::open(opts);
    ASSERT_EQ(opened.status(), Status::Ok);
    auto& machine = *opened.value();
    SnapshotStore store(root.path(), "local", 2, machine);
    ASSERT_EQ(store.loadLatest().status(), Status::NotFound);
    ASSERT_EQ(machine.advanceAppliedIndex(1, 1, "first"), Status::Ok);
    SnapshotBoundary b{1, 1, 1, "first", machine.appliedPrefix()};
    ASSERT_EQ(store.publish(b), Status::Ok);
    ASSERT_EQ(store.loadLatest().status(), Status::Ok);
    EXPECT_EQ(store.publish(b), Status::Conflict);
    EXPECT_EQ(SnapshotStore(root.path(), "local", 3, machine).loadLatest().status(),
              Status::Corruption);
    const auto dir = fs::path(root.path()) / "snapshots";
    fs::path first;
    for (const auto& item : fs::directory_iterator(dir))
        if (item.is_directory()) first = item.path();
    ASSERT_FALSE(first.empty());
    ASSERT_EQ(machine.advanceAppliedIndex(2, 2, "second"), Status::Ok);
    EXPECT_EQ(store.publish(b), Status::Conflict);
    EXPECT_EQ(store.loadLatest().value().index, 1U);
    b = {2, 2, 2, "second", machine.appliedPrefix()};
    SnapshotTimings timings;
    auto published = SnapshotStream::publishSender(store, b, timings);
    ASSERT_EQ(published.status(), Status::Ok);
    auto reopened = SnapshotStream::sender(store);
    ASSERT_EQ(reopened.status(), Status::Ok);
    EXPECT_EQ(published.value()->generation(), reopened.value()->generation());
    EXPECT_EQ(SnapshotStream::publishSender(store, b, timings).status(), Status::Conflict);
    ASSERT_TRUE(fs::exists(first / "db/CURRENT"));
    auto latest = store.loadLatest();
    ASSERT_EQ(latest.status(), Status::Ok);
    EXPECT_EQ(latest.value().config, "second");
    EXPECT_EQ(latest.value().prefix, b.prefix);
    fs::path active;
    for (const auto& item : fs::directory_iterator(dir))
        if (item.is_directory() && item.path() != first) active = item.path();
    ASSERT_FALSE(active.empty());
    const auto current = active / "db/CURRENT";
    fs::rename(current, dir / "backup");
    EXPECT_EQ(store.loadLatest().status(), Status::Corruption);
    fs::create_symlink(dir / "backup", current);
    EXPECT_EQ(store.loadLatest().status(), Status::Corruption);
    ASSERT_TRUE(fs::remove(current));
    fs::rename(dir / "backup", current);
    ASSERT_EQ(store.loadLatest().status(), Status::Ok);
    std::ofstream(current, std::ios::app) << "x";
    EXPECT_EQ(store.loadLatest().status(), Status::Corruption);
    EXPECT_EQ(SnapshotStream::sender(store).status(), Status::Corruption);
    fs::resize_file(current, fs::file_size(current) - 1);
    ASSERT_EQ(store.loadLatest().status(), Status::Ok);
    std::ofstream(dir / "MANIFEST", std::ios::app) << "x";
    EXPECT_EQ(store.loadLatest().status(), Status::Corruption);
}

class SnapshotStreamTest : public ::testing::Test {
protected:
    test::TempDir root, target;
    KVStateMachine::Options options;
    nuraft::ptr<nuraft::cluster_config> config = nuraft::cs_new<nuraft::cluster_config>(1);
    nuraft::snapshot snapshot{4, 2, config};
    std::unique_ptr<SnapshotStream> sender;
    std::string last_command;
    nuraft::ptr<nuraft::buffer> header;

    void SetUp() override {
        for (int id = 1; id <= 3; ++id) {
            config->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(
                id, "127.0.0.1:" + std::to_string(7000 + id)));
        }
        options.db_path = root.path() + "/live";
        options.cluster_id = "local";
        options.node_id = 2;
        auto opened = KVStateMachine::open(options);
        ASSERT_EQ(opened.status(), Status::Ok);
        auto& machine = *opened.value();
        const auto bytes = config->serialize();
        std::string encoded(reinterpret_cast<const char*>(bytes->data_begin()), bytes->size());
        ASSERT_EQ(machine.advanceAppliedIndex(1, 1, encoded), Status::Ok);
        std::mt19937 random(42);
        for (int i = 1; i <= 3; ++i) {
            std::string value(65536, 0);
            for (auto& c : value) c = static_cast<char>(random());
            v4::Command cmd;
            cmd.set_format_version(1);
            cmd.set_op(v4::Command::OP_PUT);
            cmd.set_key(std::to_string(i));
            cmd.set_value(value);
            cmd.set_client_id("client");
            cmd.set_request_id(i);
            last_command = cmd.SerializeAsString();
            ASSERT_EQ(machine.apply(i + 1, last_command, 2).status(), Status::Ok);
        }
        SnapshotStore store(root.path(), "local", 2, machine);
        SnapshotTimings timings;
        auto result = SnapshotStream::publishSender(
            store, {4, 2, 1, encoded, machine.appliedPrefix()}, timings);
        ASSERT_EQ(result.status(), Status::Ok);
        sender = std::move(result).value();
        bool last = true;
        ASSERT_EQ(sender->read(snapshot, 0, header, last), Status::Ok);
        ASSERT_FALSE(last);
        // 后续发布不得改变已经开始发送的代。
        ASSERT_EQ(machine.advanceAppliedIndex(5, 2, encoded), Status::Ok);
        ASSERT_EQ(store.publish({5, 2, 1, encoded, machine.appliedPrefix()}), Status::Ok);
        options.db_path = target.path();
    }
};

TEST_F(SnapshotStreamTest, StartupKeepsActiveWorkUntilNextInstallAndSkipsUnmarkedCopies) {
    options.db_path = root.path() + "/live";
    options.require_existing = true;
    auto machine = KVStateMachine::open(options);
    ASSERT_EQ(machine.status(), Status::Ok);
    SnapshotStore store(root.path(), "local", 2, *machine.value());
    auto latest = SnapshotStream::sender(store);
    ASSERT_EQ(latest.status(), Status::Ok);
    const auto dir = fs::path(root.path()) / "snapshots";
    const auto active = sender->generation();
    const auto local = latest.value()->generation();
    ASSERT_TRUE(fs::create_directory(dir / active / "work"));
    ASSERT_TRUE(fs::create_directories(dir / "gen-legacy/work"));
    ASSERT_EQ(store.collectOnStartup(local, active), Status::Ok);
    SnapshotSource source;
    source.restoreWork(active, local);
    source.publish(nuraft::cs_new<nuraft::snapshot>(5, 2, config), std::move(latest).value());
    ASSERT_EQ(source.collect(store), Status::Ok);
    EXPECT_TRUE(fs::is_directory(dir / active / "work"));

    ASSERT_EQ(machine.value()->advanceAppliedIndex(6, 2, "next"), Status::Ok);
    SnapshotTimings timings;
    auto next = SnapshotStream::publishSender(store, {6, 2, 6, "next", machine.value()->appliedPrefix()}, timings);
    ASSERT_EQ(next.status(), Status::Ok);
    const auto replacement = next.value()->generation();
    ASSERT_TRUE(fs::create_directory(dir / replacement / "work"));
    source.installed(nuraft::cs_new<nuraft::snapshot>(6, 2, config), std::move(next).value());
    ASSERT_EQ(source.collect(store), Status::Ok);
    EXPECT_FALSE(fs::exists(dir / active));
    EXPECT_TRUE(fs::is_directory(dir / replacement / "work"));
    EXPECT_TRUE(fs::is_directory(dir / "gen-legacy/work"));
}

TEST_F(SnapshotStreamTest, ConcurrentPublicationKeepsOldPeerContext) {
    options.db_path = root.path() + "/live";
    options.require_existing = true;
    auto machine = KVStateMachine::open(options);
    ASSERT_EQ(machine.status(), Status::Ok);
    SnapshotStore store(root.path(), "local", 2, *machine.value());
    auto next = SnapshotStream::sender(store);
    ASSERT_EQ(next.status(), Status::Ok);
    const auto old_dir = fs::path(root.path()) / "snapshots" / sender->generation();
    EXPECT_EQ(store.retire(next.value()->generation()), Status::Conflict);
    SnapshotSource source;
    source.publish(nuraft::cs_new<nuraft::snapshot>(4, 2, config), std::move(sender));
    void* peer = nullptr;
    bool last = false;
    nuraft::ptr<nuraft::buffer> data;
    ASSERT_EQ(source.read(snapshot, peer, 0, data, last), 0);
    std::thread publish([&] {
        source.publish(nuraft::cs_new<nuraft::snapshot>(5, 2, config), std::move(next).value());
    });
    auto observed = source.latest()->get_last_log_idx();
    EXPECT_TRUE(observed == 4 || observed == 5);
    publish.join();
    EXPECT_EQ(source.collect(store), Status::Ok);
    EXPECT_TRUE(fs::exists(old_dir));
    EXPECT_EQ(source.latest()->get_last_log_idx(), 5U);
    for (Index id = 1; !last; ++id) {
        if (source.read(snapshot, peer, id, data, last) != 0) {
            ADD_FAILURE() << "lost pinned snapshot";
            break;
        }
    }
    SnapshotSource::release(peer);
    EXPECT_EQ(peer, nullptr);
    EXPECT_EQ(source.collect(store), Status::Ok);
    EXPECT_FALSE(fs::exists(old_dir));
    EXPECT_EQ(source.read(*source.latest(), peer, 0, data, last), 0);
    SnapshotSource::release(peer);
}

TEST_F(SnapshotStreamTest, TransfersPinnedGenerationAndRetriesWithoutPublishing) {
    {
        SnapshotStream receiver(options, 1);
        Index id = 0;
        bool last = false;
        int full = 0;
        while (!last) {
            nuraft::ptr<nuraft::buffer> data;
            ASSERT_EQ(sender->read(snapshot, id, data, last), Status::Ok);
            if (data->size() == 65540) ++full;
            EXPECT_TRUE(receiver.verifiedPath().empty());
            auto retry = id;
            ASSERT_EQ(receiver.save(snapshot, id, *data, !retry, last), Status::Ok);
            ASSERT_EQ(id, retry + 1);
            ASSERT_EQ(receiver.save(snapshot, retry, *data, retry == 0, last), Status::Ok);
            EXPECT_EQ(retry, id);
        }
        EXPECT_GE(full, 2);
        EXPECT_TRUE(fs::exists(fs::path(receiver.verifiedPath()) / "CURRENT"));
        EXPECT_FALSE(fs::exists(fs::path(target.path()) / "snapshots"));
    }
    EXPECT_TRUE(fs::is_empty(target.path()));
}

TEST_F(SnapshotStreamTest, RejectsStaleWrongIdentityAndUnsafeManifest) {
    Index id = 0;
    SnapshotStream stale(options, 4);
    EXPECT_EQ(stale.save(snapshot, id, *header, true, false), Status::StaleRequest);
    auto wrong = options;
    wrong.node_id = 3;
    SnapshotStream other(wrong, 0);
    EXPECT_EQ(other.save(snapshot, id, *header, true, false), Status::Corruption);
    nuraft::snapshot mismatch(4, 3, config);
    SnapshotStream term(options, 0);
    EXPECT_EQ(term.save(mismatch, id, *header, true, false), Status::Corruption);
    v4::SnapshotManifest m;
    ASSERT_TRUE(m.ParseFromArray(header->data_begin() + 4, header->size() - 4));
    m.mutable_files(0)->set_name("../escape");
    const auto body = m.SerializeAsString();
    auto bad = nuraft::buffer::alloc(body.size() + 4);
    const auto crc = crc32c(std::string(8, 0) + body);
    for (int i = 0; i < 4; ++i) bad->data_begin()[i] = crc >> (8 * i);
    std::memcpy(bad->data_begin() + 4, body.data(), body.size());
    SnapshotStream unsafe(options, 0);
    EXPECT_EQ(unsafe.save(snapshot, id, *bad, true, false), Status::Corruption);
    EXPECT_EQ(id, 0U);
    EXPECT_TRUE(fs::is_empty(target.path()));
}

TEST_F(SnapshotStreamTest, RejectsGapDamagedBlockAndPrematureEnd) {
    nuraft::ptr<nuraft::buffer> data;
    bool last = false;
    ASSERT_EQ(sender->read(snapshot, 1, data, last), Status::Ok);
    ASSERT_FALSE(last);
    for (int mode = 0; mode < 3; ++mode) {
        SnapshotStream receiver(options, 0);
        Index id = 0;
        ASSERT_EQ(receiver.save(snapshot, id, *header, true, false), Status::Ok);
        if (mode == 0) ++id;
        if (mode == 2) data->data_begin()[0] ^= 1;
        EXPECT_EQ(receiver.save(snapshot, id, *data, false, mode == 1), Status::Corruption);
        EXPECT_TRUE(receiver.verifiedPath().empty());
    }
    EXPECT_TRUE(fs::is_empty(target.path()));
}

TEST_F(SnapshotStreamTest, InterruptedTransferAndConflictingRetryNeverPublish) {
    for (bool conflict : {false, true}) {
        SnapshotStream receiver(options, 0);
        Index id = 0;
        ASSERT_EQ(receiver.save(snapshot, id, *header, true, false), Status::Ok);
        nuraft::ptr<nuraft::buffer> data;
        bool last = false;
        do {
            ASSERT_EQ(sender->read(snapshot, id, data, last), Status::Ok);
            ASSERT_FALSE(last);
            ASSERT_EQ(receiver.save(snapshot, id, *data, false, last), Status::Ok);
        } while (data->size() == 4);
        EXPECT_TRUE(receiver.verifiedPath().empty());
        if (!conflict) continue;
        --id;
        data->data_begin()[4] ^= 1;
        // 重算传输 CRC，确保拒绝来自对已接收内容的比较。
        const auto tag = crc32c({reinterpret_cast<const char*>(header->data_begin() + 4),
                                 header->size() - 4});
        std::string bytes;
        for (unsigned i = 0; i < 8; ++i) bytes.push_back(static_cast<char>(id >> (8 * i)));
        bytes.append(reinterpret_cast<const char*>(data->data_begin() + 4), data->size() - 4);
        const auto crc = crc32cExtend(tag, bytes);
        for (unsigned i = 0; i < 4; ++i) data->data_begin()[i] = crc >> (8 * i);
        EXPECT_EQ(receiver.save(snapshot, id, *data, false, false), Status::Corruption);
        EXPECT_TRUE(receiver.verifiedPath().empty());
    }
    EXPECT_TRUE(fs::is_empty(target.path()));
}

TEST_F(SnapshotStreamTest, FinalInventoryRejectsChangedStagedFile) {
    SnapshotStream receiver(options, 0);
    Index id = 0;
    bool last = false;
    while (!last) {
        nuraft::ptr<nuraft::buffer> data;
        ASSERT_EQ(sender->read(snapshot, id, data, last), Status::Ok);
        if (last) {
            auto dir = fs::directory_iterator(target.path())->path() / "db";
            std::ofstream(fs::directory_iterator(dir)->path(), std::ios::app) << "x";
            EXPECT_EQ(receiver.save(snapshot, id, *data, false, true), Status::Corruption);
            EXPECT_TRUE(receiver.verifiedPath().empty());
        } else {
            ASSERT_EQ(receiver.save(snapshot, id, *data, id == 0, false), Status::Ok);
        }
    }
}

TEST_F(SnapshotStreamTest, RecoversIntentBeforeAndAfterWalAndPreservesVoteAndDedup) {
    for (int cut = 0; cut < 4; ++cut) {
        SCOPED_TRACE(cut);
        test::TempDir node;
        options.db_path = node.path();
        RaftNodeOptions o;
        o.data_dir = node.path();
        o.cluster_id = "local";
        o.node_id = 3;
        o.bootstrap_node_id = 1;
        for (NodeId i = 1; i <= 3; ++i) o.members.push_back({i, "127.0.0.1", 7000 + i});
        auto bytes = [](const nuraft::ptr<nuraft::buffer>& b) {
            return std::string(reinterpret_cast<const char*>(b->data_begin()), b->size());
        };
        auto cfg = bytes(config->serialize());
        auto state = bytes(nuraft::srv_state(7, 2, true, false).serialize());
        SegmentedWal::Options storage;
        storage.node_id = 3;
        storage.cluster_id = "local";
        storage.directory = node.path() + "/raft_wal";
        KVStateMachine::Options local = options;
        local.node_id = 3;
        local.db_path = node.path() + "/state_db";
        {
            auto old = KVStateMachine::open(local);
            ASSERT_EQ(old.status(), Status::Ok);
            ASSERT_EQ(old.value()->advanceAppliedIndex(1, 1, cfg), Status::Ok);
        }
        local.require_existing = true;
        std::string generation;
        {
            SnapshotStream receiver(options, 1);
            Index id = 0;
            bool last = false;
            while (!last) {
                nuraft::ptr<nuraft::buffer> data;
                ASSERT_EQ(sender->read(snapshot, id, data, last), Status::Ok);
                ASSERT_EQ(receiver.save(snapshot, id, *data, id == 0, last), Status::Ok);
            }
            auto candidate = receiver.stage(3);
            ASSERT_EQ(candidate.status(), Status::Ok);
            generation = candidate.value().generation();
            auto opened = SegmentedWal::open(storage);
            ASSERT_EQ(opened.status(), Status::Ok);
            auto& wal = *opened.value();
            ASSERT_EQ(wal.append({1, nuraft::conf, cfg}), Status::Ok);
            rocksdb::Options dbopts;
            dbopts.create_if_missing = true;
            std::unique_ptr<rocksdb::DB> meta;
            ASSERT_TRUE(rocksdb::DB::Open(dbopts, node.path() + "/raft_meta", &meta).ok());
            rocksdb::WriteOptions sync;
            sync.sync = true;
            ASSERT_TRUE(meta->Put(sync, "identity", "v1/3/local").ok());
            ASSERT_TRUE(meta->Put(sync, "config", cfg).ok());
            ASSERT_TRUE(meta->Put(sync, "state", state).ok());
            ASSERT_TRUE(meta->Put(sync, "install", "none").ok());
            EXPECT_EQ(SnapshotInstall::prepare(*meta, o, candidate.value(), 4), Status::StaleRequest);
            if (cut > 0) {
                ASSERT_EQ(SnapshotInstall::prepare(*meta, o, candidate.value(), 1), Status::Ok);
            }
            if (cut == 2) {
                ASSERT_EQ(wal.installSnapshotBoundary(4, 2), Status::Ok);
            }
            if (cut == 3) {
                std::ofstream(node.path() + "/snapshots/" + generation + "/db/CURRENT",
                              std::ios::app) << "x";
            }
        }
        auto selected = RaftNode::recoverStatePath(o);
        if (cut == 3) {
            EXPECT_EQ(selected.status(), Status::Corruption);
            auto wal = SegmentedWal::open(storage);
            ASSERT_EQ(wal.status(), Status::Ok);
            EXPECT_EQ(wal.value()->startIndex(), 1U);
            continue;
        }
        ASSERT_EQ(selected.status(), Status::Ok);
        if (!cut) {
            EXPECT_EQ(selected.value(), local.db_path);
            continue;
        }
        EXPECT_EQ(selected.value(), node.path() + "/snapshots/" + generation + "/work");
        {
            std::unique_ptr<rocksdb::DB> meta;
            ASSERT_TRUE(rocksdb::DB::OpenForReadOnly(rocksdb::Options(), node.path() + "/raft_meta",
                                                     &meta).ok());
            std::string saved;
            ASSERT_TRUE(meta->Get(rocksdb::ReadOptions(), "state", &saved).ok());
            EXPECT_EQ(saved, state);
            ASSERT_TRUE(meta->Get(rocksdb::ReadOptions(), "install", &saved).ok());
            EXPECT_EQ(saved, "none");
        }
        {
            auto old = KVStateMachine::open(local);
            ASSERT_EQ(old.status(), Status::Ok);
            EXPECT_EQ(old.value()->appliedIndex(), 1U);
        }
        local.db_path = selected.value();
        {
            auto live = KVStateMachine::open(local);
            ASSERT_EQ(live.status(), Status::Ok);
            ASSERT_EQ(live.value()->appliedIndex(), 4U);
            auto wal = SegmentedWal::open(storage);
            ASSERT_EQ(wal.status(), Status::Ok);
            ASSERT_EQ(wal.value()->termAt(4).value(), 2U);
            auto buf = nuraft::buffer::alloc(last_command.size() + 4);
            nuraft::buffer_serializer(*buf).put_str(last_command);
            ASSERT_EQ(wal.value()->append({7, nuraft::app_log, bytes(buf)}), Status::Ok);
            auto retry = live.value()->apply(5, last_command, 7);
            ASSERT_EQ(retry.status(), Status::Ok);
            EXPECT_EQ(retry.value().revision, 4U);
        }
        ASSERT_EQ(RaftNode::recoverStatePath(o).value(), local.db_path);
        auto live = KVStateMachine::open(local);
        ASSERT_EQ(live.status(), Status::Ok);
        ASSERT_EQ(RaftNode::checkpointOffline(o, *live.value()), Status::Ok);
    }
}
}  // namespace
