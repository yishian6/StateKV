#include <gtest/gtest.h>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <future>
#include <stdexcept>
#include "raft/disk_log_store.h"
#include "support/temp_dir.h"

namespace {
using namespace std::chrono_literals;

struct SyncGate {
    std::promise<void> entered;
    std::promise<void> release;
    bool fail = false;
};

// 仅拦截追加线程下一次同步，初始化与清理仍使用真实系统调用。
thread_local SyncGate* gate = nullptr;
thread_local unsigned syncs = 0;
}  // namespace

extern "C" int __real_fdatasync(int);
extern "C" int __wrap_fdatasync(int fd) {
    ++syncs;
    auto* current = gate;
    if (current) {
        gate = nullptr;
        current->entered.set_value();
        if (current->release.get_future().wait_for(5s) != std::future_status::ready ||
            current->fail) {
            errno = EIO;
            return -1;
        }
    }
    return __real_fdatasync(fd);
}

namespace {
void checkVisibility(bool fail, bool follower = false) {
    statekv::test::TempDir root;
    statekv::SegmentedWal::Options options;
    options.directory = root.path();
    options.cluster_id = "sync";
    options.node_id = 1;
    auto wal = statekv::SegmentedWal::open(options);
    ASSERT_EQ(wal.status(), statekv::Status::Ok);
    std::atomic<bool> fatal{false};
    statekv::DiskLogStore store(std::move(wal).value(), [&] { fatal = true; }, {}, {}, follower);
    auto data = nuraft::buffer::alloc(1);
    data->put(static_cast<nuraft::byte>(42));
    data->pos(0);
    auto entry = nuraft::cs_new<nuraft::log_entry>(7, data);
    SyncGate sync;
    sync.fail = fail;
    auto writer = std::async(std::launch::async, [&] {
        gate = &sync;
#ifdef STATEKV_BATCH_APPLY
        if (follower) {
            EXPECT_TRUE(store.append_follower_batch(1, {entry, entry, entry}));
            EXPECT_EQ(syncs, 1U);
            return nuraft::ulong{1};
        }
#endif
        return store.append(entry);
    });
    ASSERT_EQ(sync.entered.get_future().wait_for(2s), std::future_status::ready);
    auto metadata = std::async(std::launch::async, [&] {
        return store.start_index() == 1 && store.next_slot() == 1 && store.term_at(1) == 0;
    });
    ASSERT_EQ(metadata.wait_for(1s), std::future_status::ready);
    EXPECT_TRUE(metadata.get());
    std::promise<void> reading;
    auto reader = std::async(std::launch::async, [&] {
        reading.set_value();
        return store.log_entries(1, 2);
    });
    reading.get_future().wait();
    EXPECT_EQ(reader.wait_for(30ms), std::future_status::timeout);
    EXPECT_EQ(writer.wait_for(0ms), std::future_status::timeout);
    EXPECT_FALSE(fatal);
    sync.release.set_value();
    if (fail) {
        EXPECT_THROW(writer.get(), std::runtime_error);
        EXPECT_TRUE(fatal);
        EXPECT_EQ(store.next_slot(), 1U);
        EXPECT_FALSE(reader.get());
        EXPECT_THROW(store.append(entry), std::runtime_error);
        EXPECT_THROW(store.end_of_append_batch(1, 1), std::runtime_error);
    } else {
        EXPECT_EQ(writer.get(), 1U);
        auto logs = reader.get();
        ASSERT_TRUE(logs);
        ASSERT_EQ(logs->size(), 1U);
        EXPECT_EQ(logs->front()->get_term(), 7U);
        EXPECT_EQ(logs->front()->get_buf().get_byte(), 42);
        EXPECT_EQ(store.next_slot(), follower ? 4U : 2U);
        EXPECT_FALSE(fatal);
    }
}

#ifdef STATEKV_BATCH_APPLY
TEST(DiskLogSync, FollowerPublishesOnlyAfterSharedSync) { checkVisibility(false, true); }
TEST(DiskLogSync, FollowerSharedSyncFailureHidesBatch) { checkVisibility(true, true); }

TEST(DiskLogSync, FollowerDeclinesUnsafeRangesAndRecoversOrderedBatch) {
    statekv::test::TempDir root;
    statekv::SegmentedWal::Options options;
    options.directory = root.path();
    options.cluster_id = "follower";
    options.node_id = 2;
    auto first = nuraft::cs_new<nuraft::log_entry>(2, nuraft::buffer::alloc(1));
    auto last = nuraft::cs_new<nuraft::log_entry>(3, nuraft::buffer::alloc(1));
    first->get_buf().data_begin()[0] = 41;
    last->get_buf().data_begin()[0] = 42;
    auto config = nuraft::cs_new<nuraft::log_entry>(3, nuraft::buffer::alloc(1), nuraft::conf);
    {
        statekv::DiskLogStore disabled(statekv::SegmentedWal::open(options).value());
        EXPECT_FALSE(disabled.append_follower_batch(1, {first, last}));
    }
    {
        statekv::DiskLogStore store(statekv::SegmentedWal::open(options).value(), {}, {}, {}, true);
        EXPECT_FALSE(store.append_follower_batch(1, {}));
        EXPECT_FALSE(store.append_follower_batch(1, {first}));
        EXPECT_FALSE(store.append_follower_batch(1, {first, config}));
        EXPECT_FALSE(store.append_follower_batch(1, {first, nullptr}));
        EXPECT_FALSE(store.append_follower_batch(2, {first, last}));
        EXPECT_FALSE(store.append_follower_batch(1, std::vector<nuraft::ptr<nuraft::log_entry>>(33, first)));
        auto big = nuraft::cs_new<nuraft::log_entry>(3, nuraft::buffer::alloc(statekv::SegmentedWal::kGroupBytes));
        EXPECT_FALSE(store.append_follower_batch(1, {first, big}));
        ASSERT_EQ(store.next_slot(), 1U);
        ASSERT_TRUE(store.append_follower_batch(1, {first, last}));
        EXPECT_FALSE(store.append_follower_batch(1, {first, last}));
        const auto stats = store.followerStats();
        EXPECT_EQ(stats.batches, 1U);
        EXPECT_EQ(stats.records, 2U);
        EXPECT_EQ(stats.max_entries, 33U);
        EXPECT_EQ(stats.over_count, 1U);
        EXPECT_EQ(stats.over_bytes, 1U);
        EXPECT_EQ(stats.invalid, 2U);
        EXPECT_EQ(stats.discontinuous, 2U);
    }
    statekv::DiskLogStore reopened(statekv::SegmentedWal::open(options).value());
    ASSERT_EQ(reopened.next_slot(), 3U);
    EXPECT_EQ(reopened.term_at(1), 2U);
    EXPECT_EQ(reopened.term_at(2), 3U);
    EXPECT_EQ(reopened.entry_at(1)->get_buf().get_byte(), 41);
    EXPECT_EQ(reopened.entry_at(2)->get_buf().get_byte(), 42);
}
#endif

TEST(DiskLogSync, ReplicationWaitsForDurability) { checkVisibility(false); }
TEST(DiskLogSync, FailedSyncStopsAppendAndHidesRecord) { checkVisibility(true); }
}  // namespace
