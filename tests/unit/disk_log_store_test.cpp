#include <gtest/gtest.h>
#include <stdexcept>
#include <cstring>
#include "support/temp_dir.h"
#include "raft/disk_log_store.h"

namespace {
using statekv::DiskLogStore;

auto openWal(const std::string& dir) {
    statekv::SegmentedWal::Options o;
    o.directory = dir;
    o.cluster_id = "test";
    o.node_id = 1;
    auto opened = statekv::SegmentedWal::open(o);
    if (opened.status() != statekv::Status::Ok) throw std::runtime_error("open WAL");
    return std::move(opened).value();
}

auto entry(unsigned term) {
    auto data = nuraft::buffer::alloc(1);
    data->put(static_cast<nuraft::byte>(42));
    data->pos(0);
    return nuraft::cs_new<nuraft::log_entry>(term, data);
}

TEST(DiskLogStore, InstallRequiresDurableIntentBeforeChangingWal) {
    using Result = statekv::StatusOr<statekv::Term>;
    statekv::test::TempDir root;
    bool failed = false;
    {
        DiskLogStore store(openWal(root.path()), [&] { failed = true; },
                           [](statekv::Index index) {
                               return Result(index == 1 ? statekv::Status::StaleRequest
                                                        : statekv::Status::Unavailable);
                           });
        auto a = entry(1);
        ASSERT_EQ(store.append(a), 1U);
        EXPECT_FALSE(store.compact(1));
        EXPECT_FALSE(failed);
        EXPECT_THROW(store.compact(9), std::runtime_error);
        EXPECT_TRUE(failed);
    }
    {
        DiskLogStore store(openWal(root.path()), {}, [](statekv::Index index) {
            EXPECT_EQ(index, 9U);
            return Result(4);
        });
        ASSERT_EQ(store.term_at(1), 1U);
        ASSERT_TRUE(store.compact(9));
        EXPECT_EQ(store.start_index(), 10U);
        EXPECT_EQ(store.next_slot(), 10U);
        EXPECT_EQ(store.term_at(9), 0U);  // NuRaft 对已压缩索引的约定。
        auto a = entry(5);
        ASSERT_EQ(store.append(a), 10U);
    }
    auto wal = openWal(root.path());
    EXPECT_EQ(wal->termAt(9).value(), 4U);
    EXPECT_EQ(wal->termAt(10).value(), 5U);
}

TEST(DiskLogStore, PackRoundTripAndReplaceSuffix) {
    statekv::test::TempDir root;
    DiskLogStore source(openWal(root.path()+"/src"));
    DiskLogStore dest(openWal(root.path()+"/dst"));
    auto a = entry(1), b = entry(2);
    EXPECT_EQ(source.append(a), 1U);
    EXPECT_EQ(source.append(b), 2U);
    auto pack = source.pack(1, 2);
    ASSERT_TRUE(pack);
    dest.apply_pack(1, *pack);
    EXPECT_EQ(dest.term_at(2), 2U);
    EXPECT_EQ(dest.entry_at(1)->get_buf().get_byte(), 42);
    dest.write_at(1, b);
    EXPECT_EQ(dest.next_slot(), 2U);
    EXPECT_EQ(dest.term_at(1), 2U);
    EXPECT_EQ(dest.term_at(2), 0U);
}

TEST(DiskLogStore, RejectsHolesAndMalformedBatchesWithoutChangingSuffix) {
    bool failed = false;
    statekv::test::TempDir root;
    DiskLogStore store(openWal(root.path()), [&] { failed = true; });
    auto a = entry(1);
    store.append(a);
    auto pack = store.pack(1, 1);
    ASSERT_TRUE(pack);
    EXPECT_THROW(store.write_at(3, a), std::runtime_error);
    EXPECT_TRUE(failed);
    EXPECT_THROW(store.apply_pack(4, *pack), std::runtime_error);
    auto bad = nuraft::buffer::alloc(8);
    bad->put(std::int32_t{1});
    bad->put(std::int32_t{100});
    EXPECT_THROW(store.apply_pack(1, *bad), std::runtime_error);
    bad->pos(0);
    bad->put(std::int32_t{0});
    EXPECT_THROW(store.apply_pack(1, *bad), std::runtime_error);
    auto trailing = nuraft::buffer::alloc(pack->size() + 1);
    pack->pos(0);
    trailing->put(*pack);
    trailing->put(static_cast<nuraft::byte>(0));
    EXPECT_THROW(store.apply_pack(1, *trailing), std::runtime_error);
    EXPECT_THROW(store.pack(1, 1001), std::runtime_error);
    EXPECT_FALSE(store.compact(2));
    EXPECT_EQ(store.next_slot(), 2U);
    EXPECT_EQ(store.term_at(1), 1U);
}
TEST(DiskLogStore, ReopensPublishedBatchAndRejectsDamagedSuffix) {
    statekv::test::TempDir root;
    const auto dir = root.path() + "/dst";
    DiskLogStore source(openWal(root.path() + "/src"));
    auto a = entry(2), b = entry(3);
    source.append(a);
    source.append(b);
    auto pack = source.pack(1, 2);
    {
        DiskLogStore dest(openWal(dir));
        dest.apply_pack(1, *pack);
        auto partial = nuraft::buffer::alloc(pack->size() - 1);
        std::memcpy(partial->data_begin(), pack->data_begin(), partial->size());
        EXPECT_THROW(dest.apply_pack(2, *partial), std::runtime_error);
    }
    DiskLogStore reopened(openWal(dir));
    EXPECT_EQ(reopened.next_slot(), 3U);
    EXPECT_EQ(reopened.term_at(2), 3U);
    EXPECT_EQ(reopened.entry_at(1)->get_buf().get_byte(), 42);
}
}  // namespace
