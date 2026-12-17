/**
 * @file snapshot_receiver_test.cpp
 * @brief 验证临时文件快照接收的偏移、CRC 与重置语义。
 */

#include <gtest/gtest.h>

#include <filesystem>
#include <string>

#include "statekv/common/crc32.h"
#include "statekv/storage/snapshot_receiver.h"
#include "statekv/storage/snapshot_store.h"
#include "test_util.h"

namespace statekv {
namespace {

proto::InstallSnapshotRequest chunk(const std::string& id, Index index, Term term,
                                    const std::string& payload, std::size_t offset,
                                    std::size_t total, bool done, std::uint32_t checksum) {
    proto::InstallSnapshotRequest request;
    request.set_term(term);
    request.set_leader_id(2);
    request.set_snapshot_id(id);
    request.set_last_included_index(index);
    request.set_last_included_term(term);
    request.set_offset(offset);
    request.set_data(payload);
    request.set_done(done);
    request.set_total_size(total);
    request.set_checksum(checksum);
    return request;
}

TEST(SnapshotReceiver, WritesChunksToTempFileAndCompletes) {
    test::TempDir dir;
    const std::string temp = dir.file("snapshot.receiving.tmp");
    SnapshotReceiver receiver(temp);
    const std::string data = "0123456789";
    const std::uint32_t checksum = crc32(data);

    SnapshotStageResult result;
    ASSERT_EQ(receiver.feed(chunk("s1", 5, 2, data.substr(0, 5), 0, data.size(), false, checksum), &result),
              Status::Ok);
    EXPECT_TRUE(result.accepted);
    EXPECT_FALSE(result.complete);
    EXPECT_EQ(result.nextOffset, 5U);
    EXPECT_TRUE(std::filesystem::exists(temp));

    // 重复旧分块不能重复追加；返回当前已接收 offset。
    ASSERT_EQ(receiver.feed(chunk("s1", 5, 2, data.substr(0, 5), 0, data.size(), false, checksum), &result),
              Status::Ok);
    EXPECT_TRUE(result.accepted);
    EXPECT_EQ(result.nextOffset, 5U);

    ASSERT_EQ(receiver.feed(chunk("s1", 5, 2, data.substr(5), 5, data.size(), true, checksum), &result),
              Status::Ok);
    EXPECT_TRUE(result.accepted);
    EXPECT_TRUE(result.complete);
    EXPECT_EQ(result.data, data);
    EXPECT_FALSE(std::filesystem::exists(temp));
}

TEST(SnapshotReceiver, RejectsCrcMismatchAndOutOfOrderStart) {
    test::TempDir dir;
    const std::string temp = dir.file("snapshot.receiving.tmp");
    SnapshotReceiver receiver(temp);
    const std::string data = "abcdef";
    SnapshotStageResult result;

    ASSERT_EQ(receiver.feed(chunk("s1", 1, 1, data, 0, data.size(), true, crc32(data) ^ 1U), &result),
              Status::Ok);
    EXPECT_FALSE(result.accepted);
    EXPECT_FALSE(result.complete);
    EXPECT_FALSE(std::filesystem::exists(temp));

    // 新传输从非 0 offset 开始，要求 Leader 回到 0。
    ASSERT_EQ(receiver.feed(chunk("s2", 1, 1, data.substr(3), 3, data.size(), false, crc32(data)), &result),
              Status::Ok);
    EXPECT_TRUE(result.accepted);
    EXPECT_EQ(result.nextOffset, 0U);

    // 新 ID 会丢弃上一传输。
    ASSERT_EQ(receiver.feed(chunk("s3", 1, 1, data, 0, data.size(), true, crc32(data)), &result),
              Status::Ok);
    EXPECT_TRUE(result.complete);
    EXPECT_EQ(result.data, data);
    EXPECT_FALSE(std::filesystem::exists(temp));
}

TEST(SnapshotReceiver, DoesNotCompleteWithoutDoneFlag) {
    test::TempDir dir;
    const std::string temp = dir.file("snapshot.receiving.tmp");
    SnapshotReceiver receiver(temp);
    const std::string data = "abcdef";
    SnapshotStageResult result;
    ASSERT_EQ(receiver.feed(chunk("s1", 1, 1, data, 0, data.size(), false, crc32(data)), &result),
              Status::Ok);
    EXPECT_FALSE(result.accepted);
    EXPECT_FALSE(result.complete);
    EXPECT_FALSE(std::filesystem::exists(temp));
}

TEST(SnapshotReceiver, RejectsOversizedTransfer) {
    test::TempDir dir;
    SnapshotReceiver receiver(dir.file("snapshot.receiving.tmp"));
    proto::InstallSnapshotRequest request;
    request.set_term(1);
    request.set_leader_id(2);
    request.set_snapshot_id("big");
    request.set_last_included_index(1);
    request.set_last_included_term(1);
    request.set_total_size(static_cast<std::uint64_t>(kMaxSnapshotFileBytes) + 1);
    request.set_done(false);
    SnapshotStageResult result;
    ASSERT_EQ(receiver.feed(request, &result), Status::Ok);
    EXPECT_FALSE(result.accepted);
}

}  // namespace
}  // namespace statekv
