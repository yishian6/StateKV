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
}  // namespace

extern "C" int __real_fdatasync(int);
extern "C" int __wrap_fdatasync(int fd) {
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
void checkVisibility(bool fail) {
    statekv::test::TempDir root;
    statekv::SegmentedWal::Options options;
    options.directory = root.path();
    options.cluster_id = "sync";
    options.node_id = 1;
    auto wal = statekv::SegmentedWal::open(options);
    ASSERT_EQ(wal.status(), statekv::Status::Ok);
    std::atomic<bool> fatal{false};
    statekv::DiskLogStore store(std::move(wal).value(), [&] { fatal = true; });
    auto data = nuraft::buffer::alloc(1);
    data->put(static_cast<nuraft::byte>(42));
    data->pos(0);
    auto entry = nuraft::cs_new<nuraft::log_entry>(7, data);
    SyncGate sync;
    sync.fail = fail;
    auto writer = std::async(std::launch::async, [&] {
        gate = &sync;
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
        EXPECT_EQ(store.next_slot(), 2U);
        EXPECT_FALSE(fatal);
    }
}

TEST(DiskLogSync, ReplicationWaitsForDurability) { checkVisibility(false); }
TEST(DiskLogSync, FailedSyncStopsAppendAndHidesRecord) { checkVisibility(true); }
}  // namespace
