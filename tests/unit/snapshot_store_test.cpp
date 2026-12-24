#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>

#include "raft/snapshot_store.h"
#include "support/temp_dir.h"

namespace {
using namespace statekv;
namespace fs = std::filesystem;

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
    ASSERT_EQ(store.publish(b), Status::Ok);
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
    fs::resize_file(current, fs::file_size(current) - 1);
    ASSERT_EQ(store.loadLatest().status(), Status::Ok);
    std::ofstream(dir / "MANIFEST", std::ios::app) << "x";
    EXPECT_EQ(store.loadLatest().status(), Status::Corruption);
}
}  // namespace
