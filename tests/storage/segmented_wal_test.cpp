/**
 * @file segmented_wal_test.cpp
 * @brief 验证分段 WAL 的追加、滚动、冲突重写、压缩与崩溃恢复边界。
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <future>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "statekv/common/crc32c.h"
#include "support/temp_dir.h"
#include "wal/segmented_wal.h"
#include "wal/group_commit.h"

namespace {

using statekv::Index;
using statekv::SegmentedWal;
using statekv::Status;
using statekv::WalEntry;
using statekv::WalRecord;
using statekv::test::TempDir;

std::unique_ptr<SegmentedWal> OpenWal(const std::string& directory,
                                      std::uint64_t segment_size = 64U * 1024U * 1024U,
                                      std::string cluster_id = "cluster-a",
                                      std::uint32_t node_id = 1) {
    SegmentedWal::Options options;
    options.directory = directory;
    options.cluster_id = std::move(cluster_id);
    options.node_id = node_id;
    options.segment_size = segment_size;
    auto opened = SegmentedWal::open(std::move(options));
    if (opened.status() != Status::Ok) {
        throw std::runtime_error("wal open failed");
    }
    return std::move(opened).value();
}

WalEntry MakeEntry(std::uint64_t term, std::string payload) {
    WalEntry entry;
    entry.term = term;
    entry.type = 1;
    entry.payload = std::move(payload);
    return entry;
}

std::string ReadBinary(const std::string& path) {
    std::ifstream input(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
}

void WriteBinary(const std::string& path, const std::string& bytes) {
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    ASSERT_TRUE(output.good());
}

void AppendBinary(const std::string& path, const std::string& bytes) {
    std::ofstream output(path, std::ios::binary | std::ios::app);
    output.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    ASSERT_TRUE(output.good());
}

std::vector<std::pair<std::uint64_t, std::string>> SegmentFiles(const std::string& directory) {
    std::vector<std::pair<std::uint64_t, std::string>> result;
    for (const auto& entry : std::filesystem::directory_iterator(directory)) {
        const std::string name = entry.path().filename().string();
        if (name.rfind("wal-", 0) == 0 && name.size() > 8 &&
            name.compare(name.size() - 4, 4, ".seg") == 0) {
            const auto id = std::stoull(name.substr(4, name.size() - 8));
            result.emplace_back(id, entry.path().string());
        }
    }
    std::sort(result.begin(), result.end());
    return result;
}

TEST(SegmentedWalTest, Crc32cKnownVector) {
    EXPECT_EQ(statekv::crc32c("123456789"), 0xE3069283U);
    const auto prefix = statekv::crc32c("1234");
    EXPECT_EQ(statekv::crc32cExtend(prefix, "56789"), 0xE3069283U);
}

TEST(SegmentedWalTest, Crc32cMatchesBitwiseReferenceAcrossUnalignedTails) {
    std::string bytes;
    for (int i = 0; i < 264; ++i) bytes.push_back(static_cast<char>(i));
    for (std::size_t offset = 0; offset < 8; ++offset) {
        const auto input = std::string_view(bytes).substr(offset);
        constexpr std::uint32_t seed = 0x12345678U;
        auto expected = ~seed;
        for (std::size_t length = 0; length <= input.size(); ++length) {
            EXPECT_EQ(statekv::crc32cExtend(seed, input.substr(0, length)), ~expected);
            if (length == input.size()) break;
            expected ^= static_cast<unsigned char>(input[length]);
            for (int bit = 0; bit < 8; ++bit)
                expected = (expected >> 1) ^ ((expected & 1U) ? 0x82f63b78U : 0U);
        }
    }
}

TEST(SegmentedWalTest, EmptyOpenReopenAndAppendRead) {
    TempDir root;
    const std::string directory = root.path() + "/raft_wal";
    {
        auto wal = OpenWal(directory);
        EXPECT_EQ(wal->startIndex(), 1U);
        EXPECT_EQ(wal->nextIndex(), 1U);
        EXPECT_EQ(wal->segmentCount(), 1U);
        EXPECT_EQ(wal->flush(), Status::Ok);
    }
    {
        auto wal = OpenWal(directory);
        EXPECT_EQ(wal->startIndex(), 1U);
        EXPECT_EQ(wal->nextIndex(), 1U);
        Index assigned = 0;
        ASSERT_EQ(wal->append(MakeEntry(3, "first"), &assigned), Status::Ok);
        EXPECT_EQ(assigned, 1U);
        ASSERT_EQ(wal->append(MakeEntry(3, "second"), &assigned), Status::Ok);
        EXPECT_EQ(assigned, 2U);
        EXPECT_EQ(wal->nextIndex(), 3U);
        auto record = wal->entryAt(1);
        ASSERT_EQ(record.status(), Status::Ok);
        EXPECT_EQ(record.value().term, 3U);
        EXPECT_EQ(record.value().payload, "first");
        EXPECT_EQ(wal->termAt(2).value(), 3U);
        auto entries = wal->entries(1, 3);
        ASSERT_EQ(entries.status(), Status::Ok);
        ASSERT_EQ(entries.value().size(), 2U);
        EXPECT_EQ(entries.value()[1].payload, "second");
    }
    {
        auto wal = OpenWal(directory);
        EXPECT_EQ(wal->nextIndex(), 3U);
        EXPECT_EQ(wal->entryAt(2).value().payload, "second");
    }
}

TEST(SegmentedWalTest, RollsSegmentsAndReopensContiguously) {
    TempDir root;
    const std::string directory = root.path() + "/raft_wal";
    {
        auto wal = OpenWal(directory, 180);
        for (int index = 0; index < 8; ++index) {
            ASSERT_EQ(wal->append(MakeEntry(1, std::string(64, static_cast<char>('a' + index)))),
                      Status::Ok);
        }
        EXPECT_GT(wal->segmentCount(), 1U);
        EXPECT_EQ(wal->nextIndex(), 9U);
        EXPECT_GT(SegmentFiles(directory).size(), 1U);
    }
    {
        auto wal = OpenWal(directory, 180);
        EXPECT_EQ(wal->startIndex(), 1U);
        EXPECT_EQ(wal->nextIndex(), 9U);
        for (Index index = 1; index < 9; ++index) {
            const auto record = wal->entryAt(index);
            ASSERT_EQ(record.status(), Status::Ok);
            EXPECT_EQ(record.value().payload, std::string(64, static_cast<char>('a' + index - 1)));
        }
    }
}

TEST(SegmentedWalTest, WriteAtReplacesSuffixAcrossSegments) {
    TempDir root;
    const std::string directory = root.path() + "/raft_wal";
    {
        auto wal = OpenWal(directory, 180);
        for (int index = 0; index < 6; ++index) {
            ASSERT_EQ(wal->append(MakeEntry(1, std::string(64, static_cast<char>('a' + index)))),
                      Status::Ok);
        }
        ASSERT_EQ(wal->writeAt(4, MakeEntry(2, std::string(64, 'z'))), Status::Ok);
        EXPECT_EQ(wal->nextIndex(), 5U);
        EXPECT_EQ(wal->entryAt(4).value().payload, std::string(64, 'z'));
        EXPECT_EQ(wal->entryAt(4).value().term, 2U);
        EXPECT_EQ(wal->entryAt(5).status(), Status::NotFound);
    }
    {
        auto wal = OpenWal(directory, 180);
        EXPECT_EQ(wal->nextIndex(), 5U);
        EXPECT_EQ(wal->entryAt(3).value().payload, std::string(64, 'c'));
        EXPECT_EQ(wal->entryAt(4).value().payload, std::string(64, 'z'));
        EXPECT_EQ(wal->termAt(4).value(), 2U);
    }
}

TEST(SegmentedWalTest, CompactDropsPrefixAndKeepsBoundary) {
    TempDir root;
    const std::string directory = root.path() + "/raft_wal";
    {
        auto wal = OpenWal(directory, 180);
        for (int index = 0; index < 6; ++index) {
            ASSERT_EQ(wal->append(MakeEntry(1, std::string(64, static_cast<char>('a' + index)))),
                      Status::Ok);
        }
        ASSERT_EQ(wal->compact(3), Status::Ok);
        EXPECT_EQ(wal->startIndex(), 4U);
        EXPECT_EQ(wal->nextIndex(), 7U);
        EXPECT_EQ(wal->entryAt(3).status(), Status::NotFound);
        EXPECT_EQ(wal->entryAt(4).value().payload, std::string(64, 'd'));
        EXPECT_EQ(wal->termAt(3).value(), 1U);
        ASSERT_EQ(wal->compact(10), Status::Ok);
        EXPECT_EQ(wal->startIndex(), 11U);
        EXPECT_EQ(wal->nextIndex(), 11U);
        EXPECT_EQ(wal->entries(11, 11).status(), Status::Ok);
    }
    {
        auto wal = OpenWal(directory, 180);
        EXPECT_EQ(wal->startIndex(), 11U);
        EXPECT_EQ(wal->nextIndex(), 11U);
    }
}

TEST(SegmentedWalTest, SnapshotJumpPersistsTermAndIsIdempotent) {
    TempDir root;
    auto wal = OpenWal(root.path());
    ASSERT_EQ(wal->append(MakeEntry(1, "old")), Status::Ok);
    EXPECT_EQ(wal->installSnapshotBoundary(8, 0), Status::InvalidRequest);
    EXPECT_EQ(wal->installSnapshotBoundary(std::numeric_limits<Index>::max(), 3),
              Status::InvalidRequest);
    ASSERT_EQ(wal->installSnapshotBoundary(8, 3), Status::Ok);
    wal.reset();
    wal = OpenWal(root.path());
    EXPECT_EQ(wal->startIndex(), 9U);
    EXPECT_EQ(wal->nextIndex(), 9U);
    EXPECT_EQ(wal->termAt(8).value(), 3U);
    ASSERT_EQ(wal->append(MakeEntry(4, "new")), Status::Ok);
    EXPECT_EQ(wal->installSnapshotBoundary(7, 3), Status::InvalidRequest);
    EXPECT_EQ(wal->installSnapshotBoundary(8, 4), Status::InvalidRequest);
    EXPECT_EQ(wal->installSnapshotBoundary(10, 2), Status::InvalidRequest);
    EXPECT_EQ(wal->installSnapshotBoundary(8, 3), Status::Ok);
    EXPECT_EQ(wal->entryAt(9).value().payload, "new");
}

TEST(SegmentedWalTest, SnapshotCannotContradictProtectedPrefix) {
    TempDir root;
    {
        auto wal = OpenWal(root.path());
        ASSERT_EQ(wal->append(MakeEntry(1, "a")), Status::Ok);
        ASSERT_EQ(wal->append(MakeEntry(3, "b")), Status::Ok);
    }
    SegmentedWal::Options options;
    options.directory = root.path();
    options.cluster_id = "cluster-a";
    options.node_id = 1;
    options.protected_index = 2;
    auto opened = SegmentedWal::open(options);
    ASSERT_EQ(opened.status(), Status::Ok);
    auto& wal = *opened.value();
    EXPECT_EQ(wal.installSnapshotBoundary(1, 1), Status::InvalidRequest);
    EXPECT_EQ(wal.installSnapshotBoundary(2, 4), Status::InvalidRequest);
    EXPECT_EQ(wal.installSnapshotBoundary(8, 2), Status::InvalidRequest);
    EXPECT_EQ(wal.startIndex(), 1U);
    EXPECT_EQ(wal.entryAt(2).value().payload, "b");
    EXPECT_EQ(wal.installSnapshotBoundary(8, 3), Status::Ok);
}

TEST(SegmentedWalTest, SnapshotKeepsOnlyMatchingSuffix) {
    for (bool match : {true, false}) {
        TempDir root;
        auto wal = OpenWal(root.path(), 110);
        for (int i = 0; i < 6; ++i) {
            ASSERT_EQ(wal->append(MakeEntry(2, "old")), Status::Ok);
        }
        const auto term = match ? 2U : 3U;
        ASSERT_EQ(wal->installSnapshotBoundary(3, term), Status::Ok);
        wal.reset();
        wal = OpenWal(root.path(), 110);
        EXPECT_EQ(wal->termAt(3).value(), term);
        EXPECT_EQ(wal->startIndex(), 4U);
        EXPECT_EQ(wal->nextIndex(), match ? 7U : 4U);
        EXPECT_EQ(wal->entryAt(4).status(), match ? Status::Ok : Status::NotFound);
    }
}

TEST(SegmentedWalTest, TruncatesOnlyUnconfirmableActiveTail) {
    TempDir root;
    const std::string directory = root.path() + "/raft_wal";
    {
        auto wal = OpenWal(directory);
        ASSERT_EQ(wal->append(MakeEntry(1, "first")), Status::Ok);
        ASSERT_EQ(wal->append(MakeEntry(1, "0123456789")), Status::Ok);
    }
    const auto files = SegmentFiles(directory);
    ASSERT_EQ(files.size(), 1U);
    const std::string active = files.front().second;
    const std::string original = ReadBinary(active);

    // 1) short header at the tail
    AppendBinary(active, "short-tail");
    {
        auto wal = OpenWal(directory);
        EXPECT_EQ(wal->nextIndex(), 3U);
        EXPECT_EQ(ReadBinary(active).size(), original.size());
    }

    // 2) valid header + partial body at the tail
    {
        auto wal = OpenWal(directory);
        ASSERT_EQ(wal->append(MakeEntry(1, "0123456789")), Status::Ok);
    }
    const auto next_record = ReadBinary(active).substr(original.size());
    ASSERT_GT(next_record.size(), 2U);
    WriteBinary(active, original);
    // 合法记录头但索引重复，不能以短写为由截断。
    AppendBinary(active, original.substr(original.size() - next_record.size(), next_record.size() - 2));
    const auto damaged = ReadBinary(active);
    EXPECT_THROW(OpenWal(directory), std::runtime_error);
    EXPECT_EQ(ReadBinary(active), damaged);
    WriteBinary(active, original);
    AppendBinary(active, next_record.substr(0, next_record.size() - 2));
    {
        auto wal = OpenWal(directory);
        EXPECT_EQ(wal->nextIndex(), 3U);
        EXPECT_EQ(ReadBinary(active).size(), original.size());
        EXPECT_EQ(wal->entryAt(2).value().payload, "0123456789");
    }
}

TEST(SegmentedWalTest, NeverRepairsProtectedTail) {
    TempDir root;
    const auto dir = root.path() + "/raft_wal";
    {
        auto wal = OpenWal(dir);
        ASSERT_EQ(wal->append(MakeEntry(1, "confirmed")), Status::Ok);
    }
    const auto path = SegmentFiles(dir).at(0).second;
    const auto original = ReadBinary(path);
    SegmentedWal::Options options;
    options.directory = dir;
    options.cluster_id = "cluster-a";
    options.node_id = 1;
    options.protected_index = 1;
    for (const auto size : {std::size_t{28}, std::size_t{35}, original.size() - 1}) {
        const auto damaged = original.substr(0, size);
        WriteBinary(path, damaged);
        EXPECT_EQ(SegmentedWal::open(options).status(), Status::Corruption);
        EXPECT_EQ(ReadBinary(path), damaged);
    }
}

TEST(SegmentedWalTest, RefusesInflatedLengthWithoutTruncation) {
    TempDir root;
    const std::string directory = root.path() + "/raft_wal";
    {
        auto wal = OpenWal(directory);
        ASSERT_EQ(wal->append(MakeEntry(1, "hello")), Status::Ok);
    }
    const auto files = SegmentFiles(directory);
    ASSERT_EQ(files.size(), 1U);
    std::string bytes = ReadBinary(files.front().second);
    constexpr std::size_t length_offset = 28 + 24;  // 段头 + 记录内长度字段偏移
    ASSERT_EQ(bytes.at(length_offset), 5);
    bytes[length_offset] ^= 8;  // 5 -> 13，伪装成正文短写

    WriteBinary(files.front().second, bytes);
    SegmentedWal::Options options;
    options.directory = directory;
    options.cluster_id = "cluster-a";
    options.node_id = 1;
    EXPECT_EQ(SegmentedWal::open(std::move(options)).status(), Status::Corruption);
    EXPECT_EQ(ReadBinary(files.front().second), bytes);
}

TEST(SegmentedWalTest, RefusesInternalGapEvenWhenRemainingRecordsHaveValidChecksums) {
    TempDir root;
    const auto dir = root.path() + "/raft_wal";
    std::string path;
    std::size_t begin = 0;
    std::size_t end = 0;
    {
        auto wal = OpenWal(dir);
        ASSERT_EQ(wal->append(MakeEntry(1, "first")), Status::Ok);
        path = SegmentFiles(dir).at(0).second;
        begin = std::filesystem::file_size(path);
        ASSERT_EQ(wal->append(MakeEntry(1, "middle")), Status::Ok);
        end = std::filesystem::file_size(path);
        ASSERT_EQ(wal->append(MakeEntry(2, "last")), Status::Ok);
    }
    auto damaged = ReadBinary(path);
    damaged.erase(begin, end - begin);
    WriteBinary(path, damaged);
    SegmentedWal::Options options;
    options.directory = dir;
    options.cluster_id = "cluster-a";
    options.node_id = 1;
    EXPECT_EQ(SegmentedWal::open(options).status(), Status::Corruption);
    EXPECT_EQ(ReadBinary(path), damaged);
}

TEST(SegmentedWalTest, RefusesCompleteRecordCrcCorruption) {
    TempDir root;
    const std::string directory = root.path() + "/raft_wal";
    {
        auto wal = OpenWal(directory);
        ASSERT_EQ(wal->append(MakeEntry(1, "payload")), Status::Ok);
    }
    const auto files = SegmentFiles(directory);
    ASSERT_EQ(files.size(), 1U);
    std::string bytes = ReadBinary(files.front().second);
    ASSERT_FALSE(bytes.empty());
    bytes.back() = static_cast<char>(bytes.back() ^ 0x01);
    WriteBinary(files.front().second, bytes);
    SegmentedWal::Options options;
    options.directory = directory;
    options.cluster_id = "cluster-a";
    options.node_id = 1;
    testing::internal::CaptureStderr();
    const auto status = SegmentedWal::open(std::move(options)).status();
    const auto diagnostic = testing::internal::GetCapturedStderr();
    EXPECT_EQ(status, Status::Corruption);
    EXPECT_NE(diagnostic.find(files.front().second), std::string::npos);
    EXPECT_NE(diagnostic.find("offset=28 expected_index=1"), std::string::npos);
    EXPECT_NE(diagnostic.find("record CRC32C"), std::string::npos);
}

TEST(SegmentedWalTest, RefusesIdentityMismatch) {
    TempDir root;
    const std::string directory = root.path() + "/raft_wal";
    {
        auto wal = OpenWal(directory);
        ASSERT_EQ(wal->append(MakeEntry(1, "payload")), Status::Ok);
    }
    SegmentedWal::Options cluster_options;
    cluster_options.directory = directory;
    cluster_options.cluster_id = "cluster-b";
    cluster_options.node_id = 1;
    EXPECT_EQ(SegmentedWal::open(std::move(cluster_options)).status(), Status::Corruption);

    SegmentedWal::Options node_options;
    node_options.directory = directory;
    node_options.cluster_id = "cluster-a";
    node_options.node_id = 2;
    EXPECT_EQ(SegmentedWal::open(std::move(node_options)).status(), Status::Corruption);
}

TEST(SegmentedWalTest, MissingSealedSegmentRefusesOpen) {
    TempDir root;
    const std::string directory = root.path() + "/raft_wal";
    {
        auto wal = OpenWal(directory, 180);
        for (int index = 0; index < 8; ++index) {
            ASSERT_EQ(wal->append(MakeEntry(1, std::string(64, static_cast<char>('a' + index)))),
                      Status::Ok);
        }
        ASSERT_GT(wal->segmentCount(), 1U);
    }
    const auto files = SegmentFiles(directory);
    ASSERT_GT(files.size(), 1U);
    ASSERT_TRUE(std::filesystem::remove(files.front().second));
    SegmentedWal::Options options;
    options.directory = directory;
    options.cluster_id = "cluster-a";
    options.node_id = 1;
    EXPECT_EQ(SegmentedWal::open(std::move(options)).status(), Status::Corruption);
}

TEST(SegmentedWalTest, MissingManifestWithDataRefusesInitialization) {
    TempDir root;
    const std::string directory = root.path() + "/raft_wal";
    {
        auto wal = OpenWal(directory);
        ASSERT_EQ(wal->append(MakeEntry(1, "payload")), Status::Ok);
    }
    std::filesystem::remove(directory + "/MANIFEST");
    SegmentedWal::Options options;
    options.directory = directory;
    options.cluster_id = "cluster-a";
    options.node_id = 1;
    EXPECT_EQ(SegmentedWal::open(std::move(options)).status(), Status::Corruption);
}

TEST(SegmentedWalTest, RefusesV1ManifestWithValidChecksum) {
    TempDir root;
    const auto directory = root.path() + "/raft_wal";
    OpenWal(directory);
    const auto path = directory + "/MANIFEST";
    auto bytes = ReadBinary(path);
    ASSERT_GT(bytes.size(), 10U);
    bytes[4] = 1;
    bytes.resize(bytes.size() - 4);
    const auto crc = statekv::crc32c(bytes);
    for (unsigned shift = 0; shift < 32; shift += 8) {
        bytes.push_back(static_cast<char>((crc >> shift) & 0xff));
    }
    WriteBinary(path, bytes);
    EXPECT_THROW(OpenWal(directory), std::runtime_error);
    EXPECT_EQ(ReadBinary(path), bytes);
}

TEST(SegmentedWalTest, CorruptedManifestRefusesOpen) {
    TempDir root;
    const std::string directory = root.path() + "/raft_wal";
    {
        auto wal = OpenWal(directory);
        ASSERT_EQ(wal->append(MakeEntry(1, "payload")), Status::Ok);
    }
    const std::string manifest = directory + "/MANIFEST";
    std::string bytes = ReadBinary(manifest);
    ASSERT_GT(bytes.size(), 12U);
    bytes[8] = static_cast<char>(bytes[8] ^ 0x40);
    WriteBinary(manifest, bytes);
    SegmentedWal::Options options;
    options.directory = directory;
    options.cluster_id = "cluster-a";
    options.node_id = 1;
    EXPECT_EQ(SegmentedWal::open(std::move(options)).status(), Status::Corruption);
}

TEST(SegmentedWalTest, RejectsOutOfRangeAndIdentityErrors) {
    TempDir root;
    const std::string directory = root.path() + "/raft_wal";
    auto wal = OpenWal(directory);
    EXPECT_EQ(wal->writeAt(2, MakeEntry(1, "x")), Status::InvalidRequest);
    EXPECT_EQ(wal->writeAt(0, MakeEntry(1, "x")), Status::InvalidRequest);
    EXPECT_EQ(wal->entries(0, 1).status(), Status::InvalidRequest);
    EXPECT_EQ(wal->entryAt(1).status(), Status::NotFound);
    EXPECT_EQ(wal->append(MakeEntry(1, std::string(16U * 1024U * 1024U + 1, 'x'))),
              Status::InvalidRequest);
    EXPECT_TRUE(wal->failed());
}

}  // namespace

namespace {
TEST(WalBatch, ReadersSeeOnlyPublishedBatchesAcrossGenerationChanges) {
    TempDir root;
    auto wal = OpenWal(root.path(), 110);
    std::atomic<bool> stop{false};
    std::promise<void> started;
    auto reader = std::async(std::launch::async, [&] {
        started.set_value();
        do {
            // 批次和替换均为三条，压缩每次只移除整批。各次查询可以跨代。
            if (wal->nextIndex() % 3 != 1 || wal->startIndex() % 3 != 1) return false;
            const auto term = wal->termAt(wal->nextIndex() - 1);
            if (term.status() != Status::Ok && term.status() != Status::NotFound) return false;
        } while (!stop.load());
        return true;
    });
    started.get_future().wait();
    for (Index i = 0; i < 8; ++i) {
        const std::vector<WalEntry> batch(3, MakeEntry(i + 1, "published"));
        EXPECT_EQ(wal->appendBatch(batch).status(), Status::Ok);
        EXPECT_EQ(wal->replaceSuffix(3 * i + 1, batch), Status::Ok);
        if (i) { EXPECT_EQ(wal->compact(3 * i), Status::Ok); }
    }
    stop.store(true);
    EXPECT_TRUE(reader.get());
    EXPECT_EQ(wal->nextIndex(), 25u);
}

TEST(WalBatch, RolloverAndReopen) {
    TempDir root;
    auto wal = OpenWal(root.path(), 110);
    ASSERT_EQ(wal->append(MakeEntry(1, "a")), Status::Ok);
    const auto result = wal->appendBatch({MakeEntry(1, "b"), MakeEntry(2, "c"),
                                          MakeEntry(2, std::string(128, 'd')), MakeEntry(3, "e")});
    ASSERT_EQ(result.status(), Status::Ok);
    EXPECT_EQ(result.value(), 2U);
    EXPECT_EQ(wal->segmentCount(), 4U);
    wal.reset();
    wal = OpenWal(root.path(), 110);
    EXPECT_EQ(wal->nextIndex(), 6U);
    EXPECT_EQ(wal->entryAt(4).value().payload.size(), 128U);
    ASSERT_EQ(wal->writeAt(3, MakeEntry(4, "new")), Status::Ok);
    ASSERT_EQ(wal->compact(2), Status::Ok);
    const auto next = wal->appendBatch({MakeEntry(4, "x"), MakeEntry(4, "y")});
    ASSERT_EQ(next.value(), 4U);
    wal.reset();
    wal = OpenWal(root.path(), 110);
    EXPECT_EQ(wal->startIndex(), 3U);
    const auto all = wal->entries(3, 6);
    ASSERT_EQ(all.status(), Status::Ok);
    EXPECT_EQ(all.value()[0].payload, "new");
    EXPECT_EQ(all.value()[2].payload, "y");
}

TEST(WalBatch, RejectBeforeWriting) {
    TempDir root;
    auto wal = OpenWal(root.path());
    EXPECT_EQ(wal->appendBatch({}).status(), Status::InvalidRequest);
    EXPECT_EQ(wal->appendBatch(std::vector<WalEntry>(33)).status(), Status::InvalidRequest);
    auto big = MakeEntry(1, std::string(SegmentedWal::kGroupBytes, 'x'));
    EXPECT_EQ(wal->appendBatch({MakeEntry(1, "a"), big}).status(), Status::InvalidRequest);
    EXPECT_EQ(wal->nextIndex(), 1U);
    EXPECT_EQ(wal->appendBatch({big}).status(), Status::Ok);
}

TEST(WalBatch, DeadlineFifoByteLimitAndClose) {
    TempDir root;
    {
        statekv::GroupCommitWriter writer(OpenWal(root.path()));
        auto one = writer.submit(MakeEntry(1, "a"));
        ASSERT_EQ(one.wait_for(std::chrono::seconds(2)), std::future_status::ready);
        EXPECT_EQ(one.get().value(), 1U);
        std::vector<std::future<statekv::StatusOr<Index>>> replies;
        for (int i = 0; i < 64; ++i)
            replies.push_back(writer.submit(MakeEntry(1, std::to_string(i))));
        for (int i = 0; i < 2; ++i)
            replies.push_back(writer.submit(MakeEntry(1, std::string(150000, 'x'))));
        writer.close();
        for (std::size_t i = 0; i < replies.size(); ++i)
            ASSERT_EQ(replies[i].get().value(), i + 2);
        EXPECT_EQ(writer.submit(MakeEntry(1, "closed")).get().status(), Status::Unavailable);
    }
    auto wal = OpenWal(root.path());
    ASSERT_EQ(wal->nextIndex(), 68U);
    for (Index i = 2; i < 66; ++i) {
        const auto entry = wal->entryAt(i);
        EXPECT_EQ(entry.value().payload, std::to_string(i - 2));
    }
}
}  // namespace

TEST(WalBatch, ConcurrentProducersRetainIndexOwnership) {
    TempDir root;
    std::vector<std::string> expected(65);
    {
        statekv::GroupCommitWriter writer(OpenWal(root.path()), 8);
        auto producer = [&](char tag) {
            std::vector<std::future<statekv::StatusOr<Index>>> replies;
            for (int i = 0; i < 32; ++i)
                replies.push_back(writer.submit(MakeEntry(1, tag + std::to_string(i))));
            return replies;
        };
        auto other = std::async(std::launch::async, producer, 'b');
        auto a = producer('a');
        auto b = other.get();
        writer.close();
        for (char tag : {'a', 'b'}) {
            Index last = 0;
            int i = 0;
            for (auto& reply : tag == 'a' ? a : b) {
                const auto result = reply.get();
                ASSERT_EQ(result.status(), Status::Ok);
                const auto index = result.value();
                ASSERT_GT(index, last);
                ASSERT_LT(index, expected.size());
                ASSERT_TRUE(expected[index].empty());
                expected[index] = tag + std::to_string(i++);
                last = index;
            }
        }
    }
    auto wal = OpenWal(root.path());
    ASSERT_EQ(wal->nextIndex(), expected.size());
    for (Index i = 1; i < expected.size(); ++i) {
        const auto item = wal->entryAt(i);
        EXPECT_EQ(item.value().payload, expected[i]);
    }
}

TEST(WalBatch, SameBytesAsSingleAppendAcrossSegments) {
    TempDir singles;
    TempDir grouped;
    std::vector<WalEntry> batch;
    for (int i = 0; i < 32; ++i)
        batch.push_back(MakeEntry(1 + i / 8, std::string(i, static_cast<char>(i))));
    {
        auto left = OpenWal(singles.path(), 231);
        auto right = OpenWal(grouped.path(), 231);
        for (const auto& entry : batch) ASSERT_EQ(left->append(entry), Status::Ok);
        ASSERT_EQ(right->appendBatch(batch).status(), Status::Ok);
    }
    const auto a = SegmentFiles(singles.path());
    const auto b = SegmentFiles(grouped.path());
    ASSERT_GT(a.size(), 1U);
    ASSERT_EQ(a.size(), b.size());
    for (std::size_t i = 0; i < a.size(); ++i) {
        EXPECT_EQ(a[i].first, b[i].first);
        EXPECT_EQ(ReadBinary(a[i].second), ReadBinary(b[i].second));
    }
    EXPECT_EQ(ReadBinary(singles.path() + "/MANIFEST"), ReadBinary(grouped.path() + "/MANIFEST"));
}

TEST(WalBatch, BlockScanStopsAtSegmentAndRejectsDamagedPayload) {
    TempDir root;
    auto wal = OpenWal(root.path(), 1024);
    ASSERT_EQ(wal->replaceSuffix(1, {MakeEntry(1, "a"), MakeEntry(2, "b"),
        MakeEntry(3, std::string(300000, 'x')), MakeEntry(4, "d")}), Status::Ok);
    const auto block = wal->entries(1, 5, true);
    ASSERT_EQ(block.status(), Status::Ok);
    ASSERT_EQ(block.value().size(), 2U);
    auto large = wal->entries(3, 5, true);
    ASSERT_EQ(large.status(), Status::Ok);
    ASSERT_EQ(large.value().size(), 1U);
    EXPECT_EQ(large.value().front().payload.size(), 300000U);
    const auto path = SegmentFiles(root.path()).front().second;
    auto bytes = ReadBinary(path);
    ASSERT_FALSE(bytes.empty());
    bytes.back() ^= 1;
    WriteBinary(path, bytes);
    EXPECT_EQ(wal->entries(1, 5, true).status(), Status::Corruption);
    EXPECT_TRUE(wal->failed());
}

TEST(SegmentedWal, PreparedSuffixCannotResurrectOverwrittenOrRolledRecords) {
    for (bool roll : {false, true}) {
        TempDir root;
        auto wal = OpenWal(root.path(), 256);
        ASSERT_EQ(wal->appendBatch({MakeEntry(1, "one"), MakeEntry(1, "two"),
                                    MakeEntry(1, "obsolete")}).status(), Status::Ok);
        ASSERT_EQ(wal->prepareCompact(1), Status::Ok);
        if (roll) {
            ASSERT_EQ(wal->append(MakeEntry(2, std::string(180, 'r'))), Status::Ok);
            ASSERT_EQ(wal->segmentCount(), 2U);
        } else {
            ASSERT_EQ(wal->writeAt(3, MakeEntry(2, "changed")), Status::Ok);
        }
        ASSERT_EQ(wal->compact(1), Status::Ok);
        wal.reset();
        wal = OpenWal(root.path(), 256);
        EXPECT_EQ(wal->startIndex(), 2U);
        EXPECT_EQ(wal->entryAt(2).value().payload, "two");
        EXPECT_EQ(wal->entryAt(3).value().payload, roll ? "obsolete" : "changed");
        if (roll) { EXPECT_EQ(wal->entryAt(4).value().payload, std::string(180, 'r')); }
    }
}

TEST(SegmentedWal, PrepareRacesWithAppendsAndChecksEveryRetainedRecord) {
    TempDir root;
    auto wal = OpenWal(root.path());
    ASSERT_EQ(wal->appendBatch({MakeEntry(1, "base"), MakeEntry(1, "keep")}).status(), Status::Ok);
    auto prepare = std::async(std::launch::async, [&] { return wal->prepareCompact(1); });
    for (Index i = 3; i <= 20; ++i)
        ASSERT_EQ(wal->append(MakeEntry(2, std::to_string(i))), Status::Ok);
    ASSERT_EQ(prepare.get(), Status::Ok);
    ASSERT_EQ(wal->compact(1), Status::Ok);
    wal.reset();
    wal = OpenWal(root.path());
    EXPECT_EQ(wal->entryAt(2).value().payload, "keep");
    for (Index i = 3; i <= 20; ++i)
        EXPECT_EQ(wal->entryAt(i).value().payload, std::to_string(i));
    auto path = root.path() + "/wal-2.seg";
    auto bytes = ReadBinary(path);
    ASSERT_FALSE(bytes.empty());
    bytes.back() ^= 1;
    WriteBinary(path, bytes);
    EXPECT_EQ(wal->prepareCompact(2), Status::Corruption);
    EXPECT_TRUE(wal->failed());
}

TEST(SegmentedWal, TruncatedDraftNeverReplacesDurableLog) {
    TempDir root;
    auto wal = OpenWal(root.path());
    ASSERT_EQ(wal->appendBatch({MakeEntry(1, "base"), MakeEntry(1, "kept")}).status(), Status::Ok);
    ASSERT_EQ(wal->prepareCompact(1), Status::Ok);
    std::filesystem::resize_file(root.path() + "/wal-2.seg", 28);
    EXPECT_EQ(wal->compact(1), Status::Corruption);
    EXPECT_TRUE(wal->failed());
    wal.reset();
    wal = OpenWal(root.path());
    EXPECT_EQ(wal->startIndex(), 1U);
    EXPECT_EQ(wal->entryAt(2).value().payload, "kept");
}
