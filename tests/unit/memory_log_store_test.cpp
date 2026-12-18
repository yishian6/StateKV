#include <gtest/gtest.h>
#include <stdexcept>
#include "raft/memory_log_store.h"

namespace {
using statekv::MemoryLogStore;

auto entry(unsigned term) {
    auto data = nuraft::buffer::alloc(1);
    data->put(static_cast<nuraft::byte>(42));
    data->pos(0);
    return nuraft::cs_new<nuraft::log_entry>(term, data);
}

TEST(MemoryLogStore, PackRoundTripAndReplaceSuffix) {
    MemoryLogStore source, dest;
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

TEST(MemoryLogStore, RejectsHolesAndMalformedBatchesWithoutChangingSuffix) {
    bool failed = false;
    MemoryLogStore store([&] { failed = true; });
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
}  // namespace
