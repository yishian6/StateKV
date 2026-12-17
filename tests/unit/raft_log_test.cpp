/**
 * @file raft_log_test.cpp
 * @brief 验证 Raft 日志的全局索引、截断保护和快照边界。
 */

#include <gtest/gtest.h>

#include <limits>

#include "statekv/raft/raft_log.h"
#include "statekv/raft/storage.h"
#include "statekv/raft/transport.h"

namespace statekv {
namespace {

proto::LogEntry entry(Index index, Term term) {
    proto::LogEntry item;
    item.set_index(index);
    item.set_term(term);
    item.set_noop(true);
    return item;
}

TEST(RaftLog, EntryAtRejectsCompressedAndOutOfRangeIndices) {
    auto recovered = RaftLog::recover({2, 1}, {entry(3, 2)});
    ASSERT_EQ(recovered.status(), Status::Ok);
    const auto& log = recovered.value();
    EXPECT_EQ(log.entryAt(1).status(), Status::NotFound);
    EXPECT_EQ(log.entryAt(2).status(), Status::NotFound);
    EXPECT_EQ(log.entryAt(4).status(), Status::NotFound);
    const auto current = log.entryAt(3);
    ASSERT_EQ(current.status(), Status::Ok);
    EXPECT_EQ(current.value().term(), 2U);
}

TEST(RaftLog, EmptyLogHasVirtualPredecessor) {
    RaftLog log;
    EXPECT_EQ(log.lastIndex(), 0U);
    EXPECT_EQ(log.termAt(0), 0U);
    EXPECT_FALSE(log.termAt(1));
    const auto empty = log.slice(1, 1024);
    ASSERT_EQ(empty.status(), Status::Ok);
    EXPECT_TRUE(empty.value().empty());
    EXPECT_EQ(log.slice(0, 1024).status(), Status::NotFound);
    EXPECT_EQ(log.slice(2, 1024).status(), Status::InvalidRequest);
}

TEST(RaftLog, AppendsAndSlicesWithinTheByteBudget) {
    RaftLog log;
    const auto first = entry(1, 1);
    const auto second = entry(2, 2);
    ASSERT_EQ(log.truncateAndAppend(1, {first, second}, 0), Status::Ok);
    EXPECT_EQ(log.lastIndex(), 2U);
    EXPECT_EQ(log.termAt(1), 1U);
    EXPECT_EQ(log.termAt(2), 2U);

    const auto budget = first.ByteSizeLong();
    const auto slice = log.slice(1, budget);
    ASSERT_EQ(slice.status(), Status::Ok);
    ASSERT_EQ(slice.value().size(), 1U);
    EXPECT_EQ(slice.value().front().index(), 1U);

    const auto undersized = log.slice(1, budget - 1);
    // 小预算也不能跳过放不下的首条，调用方可据此调整批次预算。
    ASSERT_EQ(undersized.status(), Status::Ok);
    EXPECT_TRUE(undersized.value().empty());
}

TEST(RaftLog, ProtectedPrefixCannotBeTruncated) {
    RaftLog log;
    ASSERT_EQ(log.truncateAndAppend(1, {entry(1, 1), entry(2, 1), entry(3, 2)}, 0), Status::Ok);

    // 即使新条目与已提交前缀的任期相同，显式截断请求也必须被拒绝。
    EXPECT_EQ(log.truncateAndAppend(2, {entry(2, 1)}, 2), Status::InvalidRequest);
    EXPECT_EQ(log.lastIndex(), 3U);
    EXPECT_EQ(log.termAt(3), 2U);

    ASSERT_EQ(log.truncateAndAppend(3, {entry(3, 3), entry(4, 3)}, 2), Status::Ok);
    EXPECT_EQ(log.lastIndex(), 4U);
    EXPECT_EQ(log.termAt(2), 1U);
    EXPECT_EQ(log.termAt(3), 3U);
    ASSERT_EQ(log.truncateAndAppend(4, {}, 2), Status::Ok);
    EXPECT_EQ(log.lastIndex(), 3U);
}

TEST(RaftLog, ValidatesEntireSuffixBeforeMutation) {
    RaftLog log;
    ASSERT_EQ(log.truncateAndAppend(1, {entry(1, 1), entry(2, 2), entry(3, 3)}, 0), Status::Ok);

    // 批中首条合法、第二条跳号时，保留原后缀，防止边校验边修改。
    EXPECT_EQ(log.truncateAndAppend(2, {entry(2, 4), entry(4, 4)}, 1), Status::InvalidRequest);
    EXPECT_EQ(log.truncateAndAppend(2, {entry(2, 4), entry(3, 2)}, 1), Status::InvalidRequest);
    EXPECT_EQ(log.truncateAndAppend(3, {entry(3, 1)}, 2), Status::InvalidRequest);
    EXPECT_EQ(log.truncateAndAppend(5, {entry(5, 3)}, 2), Status::InvalidRequest);
    EXPECT_EQ(log.truncateAndAppend(4, {entry(4, 0)}, 2), Status::InvalidRequest);
    EXPECT_EQ(log.truncateAndAppend(4, {entry(4, 3)}, 4), Status::InvalidRequest);
    EXPECT_EQ(log.lastIndex(), 3U);
    EXPECT_EQ(log.termAt(2), 2U);
    EXPECT_EQ(log.termAt(3), 3U);
}

TEST(RaftLog, CompactionRetainsTheBoundaryTermAndGlobalSuffixIndices) {
    RaftLog log;
    ASSERT_EQ(log.truncateAndAppend(1, {entry(1, 1), entry(2, 1), entry(3, 2)}, 0), Status::Ok);
    EXPECT_EQ(log.compact(2, 1), Status::InvalidRequest);
    ASSERT_EQ(log.compact(2, 2), Status::Ok);

    EXPECT_EQ(log.snapshotMeta().lastIncludedIndex, 2U);
    EXPECT_EQ(log.snapshotMeta().lastIncludedTerm, 1U);
    // 已压缩的边界可验证前驱任期，但不可再作为日志条目复制。
    EXPECT_FALSE(log.termAt(1));
    EXPECT_EQ(log.termAt(2), 1U);
    EXPECT_EQ(log.slice(2, 1024).status(), Status::NotFound);
    const auto suffix = log.slice(3, 1024);
    ASSERT_EQ(suffix.status(), Status::Ok);
    ASSERT_EQ(suffix.value().size(), 1U);
    EXPECT_EQ(suffix.value().front().index(), 3U);

    EXPECT_EQ(log.truncateAndAppend(3, {entry(3, 2)}, 1), Status::InvalidRequest);
    EXPECT_EQ(log.compact(1, 3), Status::InvalidRequest);
    EXPECT_EQ(log.compact(2, 3), Status::Ok);
    ASSERT_EQ(log.compact(3, 3), Status::Ok);
    EXPECT_EQ(log.termAt(3), 2U);
    EXPECT_EQ(log.lastIndex(), 3U);
    ASSERT_EQ(log.truncateAndAppend(4, {entry(4, 3)}, 3), Status::Ok);
    EXPECT_EQ(log.lastIndex(), 4U);
}

TEST(RaftLog, RecoversSnapshotAndRejectsInconsistentSuffix) {
    const auto recovered = RaftLog::recover({7, 3}, {entry(8, 3), entry(9, 4)});
    ASSERT_EQ(recovered.status(), Status::Ok);
    EXPECT_EQ(recovered.value().termAt(7), 3U);
    EXPECT_EQ(recovered.value().termAt(9), 4U);
    EXPECT_EQ(RaftLog::recover({0, 1}, {}).status(), Status::Corruption);
    EXPECT_EQ(RaftLog::recover({7, 0}, {}).status(), Status::Corruption);
    EXPECT_EQ(RaftLog::recover({7, 3}, {entry(9, 4)}).status(), Status::Corruption);
    EXPECT_EQ(RaftLog::recover({7, 3}, {entry(8, 2)}).status(), Status::Corruption);
}

TEST(RaftLog, IndexArithmeticDoesNotWrapAtTheUpperBoundary) {
    // 临界恢复后不能因计算下一索引而把 0 当成有效日志位置。
    const Index maximum = std::numeric_limits<Index>::max();
    auto recovered = RaftLog::recover({maximum - 1, 3}, {entry(maximum, 3)});
    ASSERT_EQ(recovered.status(), Status::Ok);
    auto log = std::move(recovered).value();
    EXPECT_EQ(log.termAt(maximum), 3U);
    EXPECT_EQ(log.truncateAndAppend(0, {entry(0, 4)}, maximum), Status::InvalidRequest);
    ASSERT_EQ(log.compact(maximum, maximum), Status::Ok);
    EXPECT_EQ(log.lastIndex(), maximum);
    EXPECT_EQ(log.slice(maximum, 1024).status(), Status::NotFound);
    EXPECT_EQ(RaftLog::recover({maximum, 3}, {entry(0, 4)}).status(), Status::Corruption);
}

}  // namespace
}  // namespace statekv
