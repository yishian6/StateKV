#include <gtest/gtest.h>
#include "statekv/raft/raft_node.h"

namespace {
using statekv::RaftNodeOptions;

void checkProfile(const RaftNodeOptions& options, bool optimized) {
    EXPECT_EQ(options.group_commit, optimized);
    EXPECT_EQ(options.apply_batch, optimized ? 8U : 1U);
    EXPECT_EQ(options.follower_batch, optimized);
    EXPECT_EQ(options.read_index, optimized);
    EXPECT_EQ(options.async_snapshot, optimized);
    EXPECT_EQ(options.snapshot_distance, 10000);
    EXPECT_EQ(RaftNodeOptions::kReservedLogItems, 5000);
}

TEST(RaftOptionsTest, DefaultsMatchBuildAndBaselineIsAlwaysAvailable) {
#ifdef STATEKV_BATCH_APPLY
    checkProfile(RaftNodeOptions{}, true);
#else
    checkProfile(RaftNodeOptions{}, false);
#endif
    checkProfile(RaftNodeOptions{RaftNodeOptions::Profile::Baseline}, false);
}
}  // namespace
