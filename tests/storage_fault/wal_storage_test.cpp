/**
 * @file wal_storage_test.cpp
 * @brief S01/S02/S03/S05 与 WalStorage 基础恢复测试。
 */

#include <gtest/gtest.h>

#include <stdexcept>
#include <string>
#include <vector>

#include "statekv/common/clock.h"
#include "statekv/raft/raft_core.h"
#include "statekv/storage/manifest.h"
#include "statekv/storage/wal_storage.h"
#include "sim_cluster.h"
#include "test_util.h"

namespace statekv {
namespace {

using namespace std::chrono_literals;

proto::LogEntry entry(Index index, Term term, const std::string& key) {
    proto::LogEntry item;
    item.set_index(index);
    item.set_term(term);
    auto* command = item.mutable_command();
    command->set_client_id("client");
    command->set_request_id(index);
    command->set_op(proto::KV_OP_PUT);
    command->set_key(key);
    command->set_value("value");
    return item;
}

std::unique_ptr<WalStorage> openStorage(const std::string& dir) {
    auto opened = WalStorage::open(dir);
    if (opened.status() != Status::Ok) {
        return nullptr;
    }
    return std::move(opened).value();
}

std::vector<proto::LogEntry> baselineEntries() {
    return {entry(1, 1, "a"), entry(2, 1, "b"), entry(3, 2, "c")};
}

void createBaseline(const std::string& dir) {
    auto storage = openStorage(dir);
    ASSERT_NE(storage, nullptr);
    ASSERT_EQ(storage->saveHardState({2, 0}), Status::Ok);
    auto entries = baselineEntries();
    ASSERT_EQ(storage->appendBatch(1, {entries[0]}), Status::Ok);
    ASSERT_EQ(storage->appendBatch(2, {entries[1], entries[2]}), Status::Ok);
}

bool isPrefix(const std::vector<proto::LogEntry>& prefix,
              const std::vector<proto::LogEntry>& full) {
    if (prefix.size() > full.size()) {
        return false;
    }
    for (std::size_t i = 0; i < prefix.size(); ++i) {
        if (prefix[i].SerializeAsString() != full[i].SerializeAsString()) {
            return false;
        }
    }
    return true;
}

TEST(WalStorage, WritesAndRecoversHardStateAndLogBatches) {
    test::TempDir dir;
    auto storage = openStorage(dir.path());
    ASSERT_NE(storage, nullptr);
    EXPECT_EQ(storage->generation(), 0U);
    EXPECT_EQ(storage->saveHardState({3, 2}), Status::Ok);
    auto entries = baselineEntries();
    ASSERT_EQ(storage->appendBatch(1, {entries[0]}), Status::Ok);
    ASSERT_EQ(storage->appendBatch(2, {entries[1], entries[2]}), Status::Ok);
    storage.reset();

    auto reopened = openStorage(dir.path());
    ASSERT_NE(reopened, nullptr);
    auto recovered = reopened->recover();
    ASSERT_EQ(recovered.status(), Status::Ok);
    const auto state = std::move(recovered).value();
    EXPECT_EQ(state.hardState.currentTerm, 3U);
    EXPECT_EQ(state.hardState.votedFor, 2U);
    EXPECT_EQ(state.snapshot.meta.lastIncludedIndex, 0U);
    ASSERT_EQ(state.entries.size(), 3U);
    EXPECT_EQ(state.entries[2].index(), 3U);
    EXPECT_EQ(state.entries[2].term(), 2U);
}

TEST(WalStorage, ExclusiveDirectoryLockPrecedesRecovery) {
    test::TempDir dir;
    auto first = openStorage(dir.path());
    ASSERT_NE(first, nullptr);
    test::writeBytes(dir.file("wal.1.tmp"), "active");
    EXPECT_EQ(WalStorage::open(dir.path()).status(), Status::Unavailable);
    EXPECT_EQ(test::readBytes(dir.file("wal.1.tmp")), "active");
    first.reset();
    EXPECT_NE(openStorage(dir.path()), nullptr);
    EXPECT_FALSE(std::filesystem::exists(dir.file("wal.1.tmp")));
}

TEST(WalStorage, BatchReplacesSuffixAtomically) {
    test::TempDir dir;
    auto storage = openStorage(dir.path());
    ASSERT_NE(storage, nullptr);
    ASSERT_EQ(storage->saveHardState({3, 0}), Status::Ok);
    auto entries = baselineEntries();
    ASSERT_EQ(storage->appendBatch(1, entries), Status::Ok);
    const auto replacement = entry(2, 3, "replacement");
    ASSERT_EQ(storage->appendBatch(2, {replacement}), Status::Ok);
    storage.reset();

    auto reopened = openStorage(dir.path());
    ASSERT_NE(reopened, nullptr);
    const auto state = std::move(reopened->recover()).value();
    ASSERT_EQ(state.entries.size(), 2U);
    EXPECT_EQ(state.entries[0].index(), 1U);
    EXPECT_EQ(state.entries[1].SerializeAsString(), replacement.SerializeAsString());
}

TEST(WalStorage, S01EveryTailTruncationRecoversCompletePrefix) {
    test::TempDir source;
    auto writer = openStorage(source.path());
    ASSERT_NE(writer, nullptr);
    const auto walSize = [&] { return std::filesystem::file_size(source.file("wal.0")); };
    const auto initialEnd = walSize();
    ASSERT_EQ(writer->saveHardState({2, 1}), Status::Ok);
    const auto voteEnd = walSize();
    const auto entries = baselineEntries();
    ASSERT_EQ(writer->appendBatch(1, {entries[0]}), Status::Ok);
    const auto firstEnd = walSize();
    ASSERT_EQ(writer->appendBatch(2, {entries[1], entries[2]}), Status::Ok);
    writer.reset();
    const std::string wal = test::readBytes(source.file("wal.0"));
    const std::string manifest = test::readBytes(source.file("manifest"));
    ASSERT_GT(wal.size(), kWALFileHeaderBytes);

    for (std::size_t cut = kWALFileHeaderBytes; cut <= wal.size(); ++cut) {
        test::TempDir target;
        test::writeBytes(target.file("manifest"), manifest);
        test::writeBytes(target.file("wal.0"), std::string_view(wal).substr(0, cut));

        auto storage = openStorage(target.path());
        ASSERT_NE(storage, nullptr) << "cut=" << cut;
        auto recovered = storage->recover();
        ASSERT_EQ(recovered.status(), Status::Ok) << "cut=" << cut;
        const auto state = std::move(recovered).value();
        SCOPED_TRACE(cut);
        EXPECT_EQ(state.hardState.currentTerm, cut >= voteEnd ? 2U : 0U);
        EXPECT_EQ(state.hardState.votedFor, cut >= voteEnd ? 1U : 0U);
        EXPECT_EQ(state.entries.size(), cut == wal.size() ? 3U : cut >= firstEnd ? 1U : 0U);
        EXPECT_TRUE(isPrefix(state.entries, entries));
        std::size_t expectedEnd = kWALFileHeaderBytes;
        for (auto end : {initialEnd, voteEnd, firstEnd, walSize()}) {
            if (end <= cut) {
                expectedEnd = end;
            }
        }
        EXPECT_EQ(test::readBytes(target.file("wal.0")), wal.substr(0, expectedEnd));
    }
}

TEST(WalStorage, S02EveryWalByteCorruptionIsRejected) {
    test::TempDir source;
    createBaseline(source.path());
    const std::string wal = test::readBytes(source.file("wal.0"));
    const std::string manifest = test::readBytes(source.file("manifest"));

    for (std::size_t index = 0; index < wal.size(); ++index) {
        test::TempDir target;
        test::writeBytes(target.file("manifest"), manifest);
        std::string corrupt = wal;
        corrupt[index] = static_cast<char>(corrupt[index] ^ 0xff);
        test::writeBytes(target.file("wal.0"), corrupt);

        auto opened = WalStorage::open(target.path());
        EXPECT_EQ(opened.status(), Status::Corruption) << "byte=" << index;
        // 拒启不能顺手截断文件，否则可能丢掉仍可恢复的数据。
        EXPECT_EQ(test::readBytes(target.file("wal.0")).size(), corrupt.size())
            << "byte=" << index;
    }
}

TEST(WalStorage, MissingManifestPreservesPopulatedWal) {
    test::TempDir dir;
    createBaseline(dir.path());
    const auto wal = test::readBytes(dir.file("wal.0"));
    ASSERT_TRUE(std::filesystem::remove(dir.file("manifest")));
    EXPECT_EQ(WalStorage::open(dir.path()).status(), Status::Corruption);
    EXPECT_EQ(test::readBytes(dir.file("wal.0")), wal);
    EXPECT_FALSE(std::filesystem::exists(dir.file("manifest")));
}

TEST(WalStorage, InitialWalCanFinishInterruptedBootstrap) {
    test::TempDir dir;
    ASSERT_NE(openStorage(dir.path()), nullptr);
    ASSERT_TRUE(std::filesystem::remove(dir.file("manifest")));
    ASSERT_NE(openStorage(dir.path()), nullptr);
    EXPECT_TRUE(std::filesystem::exists(dir.file("manifest")));
}

TEST(WalStorage, MissingManifestRejectsDamagedInitialWalAndOtherGenerations) {
    test::TempDir dir;
    ASSERT_NE(openStorage(dir.path()), nullptr);
    ASSERT_TRUE(std::filesystem::remove(dir.file("manifest")));
    const auto initial = test::readBytes(dir.file("wal.0"));
    ASSERT_FALSE(initial.empty());
    auto corrupt = initial;
    corrupt.back() ^= 1;
    test::writeBytes(dir.file("wal.0"), corrupt);
    EXPECT_EQ(WalStorage::open(dir.path()).status(), Status::Corruption);
    EXPECT_EQ(test::readBytes(dir.file("wal.0")), corrupt);

    test::writeBytes(dir.file("wal.0"), initial);
    test::writeBytes(dir.file("snapshot.1"), "data");
    EXPECT_EQ(WalStorage::open(dir.path()).status(), Status::Corruption);
    EXPECT_EQ(test::readBytes(dir.file("wal.0")), initial);
    EXPECT_EQ(test::readBytes(dir.file("snapshot.1")), "data");
    EXPECT_FALSE(std::filesystem::exists(dir.file("manifest")));
}

TEST(WalStorage, NonRegularManifestDoesNotTriggerBootstrap) {
    test::TempDir dir;
    ASSERT_TRUE(std::filesystem::create_directory(dir.file("manifest")));
    EXPECT_EQ(WalStorage::open(dir.path()).status(), Status::Corruption);
    EXPECT_FALSE(std::filesystem::exists(dir.file("wal.0")));
}

TEST(WalStorage, TemporaryFilesOutsideStorageArePreserved) {
    test::TempDir dir;
    test::writeBytes(dir.file("notes.tmp"), "keep");
    test::writeBytes(dir.file("wal.0.tmp"), "partial");
    ASSERT_NE(openStorage(dir.path()), nullptr);
    EXPECT_EQ(test::readBytes(dir.file("notes.tmp")), "keep");
    EXPECT_FALSE(std::filesystem::exists(dir.file("wal.0.tmp")));
}

TEST(WalStorage, RejectsCorruptManifest) {
    test::TempDir dir;
    createBaseline(dir.path());
    std::string manifest = test::readBytes(dir.file("manifest"));
    manifest[8] ^= 0x20;
    test::writeBytes(dir.file("manifest"), manifest);
    auto opened = WalStorage::open(dir.path());
    EXPECT_EQ(opened.status(), Status::Corruption);
}

TEST(WalStorage, S05RecoveryDoesNotApplyUncommittedSuffix) {
    test::TempDir dir;
    createBaseline(dir.path());
    auto storage = openStorage(dir.path());
    ASSERT_NE(storage, nullptr);

    RaftConfig config;
    config.nodeId = 1;
    config.peers = {2, 3};
    config.heartbeatInterval = std::chrono::milliseconds(50);
    config.electionTimeoutMin = std::chrono::milliseconds(300);
    config.electionTimeoutMax = std::chrono::milliseconds(600);
    class NullTransport final : public Transport {
    public:
        void send(NodeId, proto::Envelope) override {}
    } transport;
    SystemClock clock;
    std::size_t applied = 0;
    auto core = RaftCore::create(config, *storage, transport, clock,
                                 [&applied](const proto::LogEntry&) { ++applied; });
    ASSERT_EQ(core.status(), Status::Ok);
    auto handle = std::move(core).value();
    EXPECT_EQ(handle->commitIndex(), 0U);
    EXPECT_EQ(handle->lastApplied(), 0U);
    EXPECT_EQ(applied, 0U);
    EXPECT_EQ(handle->log().lastIndex(), 3U);
}

struct SimulatedCrash {};

void prepareSnapshotBaseline(const std::string& dir) {
    auto storage = openStorage(dir);
    ASSERT_NE(storage, nullptr);
    ASSERT_EQ(storage->saveHardState({3, 0}), Status::Ok);
    auto entries = baselineEntries();
    ASSERT_EQ(storage->appendBatch(1, entries), Status::Ok);
}

TEST(WalStorage, S03SnapshotPublishCrashAtEveryStepLeavesWholeGeneration) {
    Snapshot snapshot;
    snapshot.meta = {2, 1};
    snapshot.data = "snapshot-data";
    const std::vector<proto::LogEntry> retained = {entry(3, 2, "c")};

    const StorageFaultPoint points[] = {
        StorageFaultPoint::SnapshotTmpSynced, StorageFaultPoint::WalTmpSynced,
        StorageFaultPoint::SnapshotRenamed,   StorageFaultPoint::WalRenamed,
        StorageFaultPoint::FilesDirSynced,    StorageFaultPoint::ManifestTmpSynced,
        StorageFaultPoint::ManifestRenamed,   StorageFaultPoint::ManifestDirSynced,
        StorageFaultPoint::OldFilesRemoved,
    };

    for (const StorageFaultPoint point : points) {
        test::TempDir dir;
        prepareSnapshotBaseline(dir.path());
        auto storage = openStorage(dir.path());
        ASSERT_NE(storage, nullptr);
        bool hit = false;
        storage->setFaultHookForTesting([point, &hit](StorageFaultPoint current) {
            if (current == point) {
                hit = true;
                throw SimulatedCrash{};
            }
        });
        try {
            const auto result = storage->saveSnapshot(snapshot, retained);
            FAIL() << "未触发崩溃点，返回 " << static_cast<int>(result);
        } catch (const SimulatedCrash&) {
        }
        EXPECT_TRUE(hit) << "point=" << static_cast<int>(point);
        storage.reset();

        auto reopened = openStorage(dir.path());
        ASSERT_NE(reopened, nullptr);
        auto recovered = reopened->recover();
        ASSERT_EQ(recovered.status(), Status::Ok);
        const auto state = std::move(recovered).value();
        EXPECT_EQ(state.hardState.currentTerm, 3U);
        EXPECT_EQ(reopened->generation(), point >= StorageFaultPoint::ManifestRenamed ? 1U : 0U);
        if (state.snapshot.meta.lastIncludedIndex == 0) {
            // 旧代：snapshot 为空，日志仍是 1..3。
            ASSERT_EQ(state.entries.size(), 3U);
            EXPECT_TRUE(isPrefix(state.entries, baselineEntries()));
        } else {
            // 新代：snapshot 边界 2 + 保留后缀 3，二者必须同代。
            ASSERT_EQ(state.snapshot.meta.lastIncludedIndex, 2U);
            EXPECT_EQ(state.snapshot.meta.lastIncludedTerm, 1U);
            EXPECT_EQ(state.snapshot.data, "snapshot-data");
            ASSERT_EQ(state.entries.size(), 1U);
            EXPECT_EQ(state.entries[0].index(), 3U);
            EXPECT_TRUE(isPrefix(state.entries, retained));
        }
    }
}

TEST(WalStorage, SuccessfulSnapshotPublicationDeletesOldGeneration) {
    test::TempDir dir;
    prepareSnapshotBaseline(dir.path());
    auto storage = openStorage(dir.path());
    ASSERT_NE(storage, nullptr);
    Snapshot snapshot;
    snapshot.meta = {2, 1};
    snapshot.data = "snapshot-data";
    ASSERT_EQ(storage->saveSnapshot(snapshot, {entry(3, 2, "c")}), Status::Ok);
    EXPECT_EQ(storage->generation(), 1U);
    storage.reset();

    EXPECT_TRUE(test::readBytes(dir.file("snapshot.1")).size() > 0);
    EXPECT_TRUE(test::readBytes(dir.file("wal.1")).size() > 0);
    EXPECT_FALSE(std::filesystem::exists(dir.file("snapshot.0")));
    EXPECT_FALSE(std::filesystem::exists(dir.file("wal.0")));

    auto reopened = openStorage(dir.path());
    ASSERT_NE(reopened, nullptr);
    const auto state = std::move(reopened->recover()).value();
    EXPECT_EQ(state.snapshot.meta.lastIncludedIndex, 2U);
    EXPECT_EQ(state.snapshot.data, "snapshot-data");
    ASSERT_EQ(state.entries.size(), 1U);
    EXPECT_EQ(state.entries[0].index(), 3U);
}

TEST(WalStorage, S04LaggingFollowerInstallsSnapshotAndCatchesUp) {
    test::TempDir dirs[3];

    sim::SimCluster::Options options;
    options.seed = 17;
    options.step = std::chrono::milliseconds(10);
    options.heartbeat = std::chrono::milliseconds(20);
    options.electionMin = std::chrono::milliseconds(80);
    options.electionMax = std::chrono::milliseconds(160);
    options.snapshotThreshold = 3;
    options.network.minLatency = std::chrono::milliseconds(1);
    options.network.maxLatency = std::chrono::milliseconds(5);
    options.network.dropPercent = 5;
    options.storageFactory = [&dirs](NodeId id) -> std::unique_ptr<Storage> {
        auto opened = WalStorage::open(dirs[id - 1].path());
        if (opened.status() != Status::Ok) {
            return nullptr;
        }
        return std::move(opened).value();
    };

    sim::SimCluster cluster(options);
    EXPECT_TRUE(cluster.storage(1).supportsSnapshotStaging());
    ASSERT_TRUE(cluster.runUntil([&cluster] { return cluster.leader() != 0; }, 4000ms))
        << cluster.failure();
    const NodeId leader = cluster.leader();
    const NodeId follower = leader == 3 ? 2 : 3;
    cluster.crash(follower);

    Index last = 0;
    for (std::uint64_t requestId = 1; requestId <= 12; ++requestId) {
        proto::KvRequest request;
        request.set_client_id("client-" + std::to_string(requestId));
        request.set_request_id(1);
        request.set_op(proto::KV_OP_PUT);
        request.set_key("key-" + std::to_string(requestId));
        request.set_value(std::string(8000, 'v') + std::to_string(requestId));
        const auto proposed = cluster.propose(leader, request);
        ASSERT_EQ(proposed.status(), Status::Ok);
        last = proposed.value();
        ASSERT_TRUE(cluster.runUntil(
            [&cluster, leader, last] { return cluster.core(leader).commitIndex() >= last; },
            2000ms))
            << cluster.failure();
    }
    cluster.runFor(300ms);
    ASSERT_TRUE(cluster.ok()) << cluster.failure();
    ASSERT_GT(cluster.core(leader).log().snapshotMeta().lastIncludedIndex, 0U);

    // 重启落后的 Follower；它只能通过分块安装快照追上。
    cluster.restart(follower);
    ASSERT_TRUE(cluster.runUntil(
        [&cluster, follower, last] { return cluster.core(follower).lastApplied() >= last; },
        5000ms))
        << cluster.failure();
    ASSERT_TRUE(cluster.ok()) << cluster.failure();
    EXPECT_GT(cluster.core(follower).log().snapshotMeta().lastIncludedIndex, 0U);
    auto recovered = cluster.storage(follower).recover();
    ASSERT_EQ(recovered.status(), Status::Ok);
    EXPECT_FALSE(recovered.value().snapshot.data.empty());
    // 接收临时文件必须在安装完成后清理，不能留下无界临时数据。
    EXPECT_FALSE(std::filesystem::exists(dirs[follower - 1].file("snapshot.receiving.tmp")));
    EXPECT_TRUE(std::filesystem::exists(dirs[follower - 1].file("manifest")));

    // 安装快照后再次崩溃重启：状态机必须从新代快照恢复，而不是从空状态重放。
    const Index installed = cluster.core(follower).log().snapshotMeta().lastIncludedIndex;
    cluster.crash(follower);
    cluster.restart(follower);
    EXPECT_EQ(cluster.core(follower).lastApplied(), installed);
    EXPECT_EQ(cluster.stateMachine(follower).lastApplied(), installed);
    cluster.runFor(500ms);
    ASSERT_TRUE(cluster.ok()) << cluster.failure();
    EXPECT_GE(cluster.core(follower).lastApplied(), installed);
}

}  // namespace
}  // namespace statekv
