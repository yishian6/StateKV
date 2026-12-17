/**
 * @file storage_codec_test.cpp
 * @brief 验证 WAL Codec、Manifest 与 SnapshotStore 的格式边界。
 */

#include <gtest/gtest.h>

#include <string>
#include <vector>

#include "statekv/storage/manifest.h"
#include "statekv/storage/snapshot_store.h"
#include "statekv/storage/wal_codec.h"

namespace statekv {
namespace {

TEST(WalCodec, FileHeaderRoundTripAndVersionCheck) {
    const std::string header = encodeWalFileHeader(7);
    ASSERT_EQ(header.size(), kWALFileHeaderBytes);
    std::uint64_t generation = 0;
    EXPECT_EQ(decodeWalFileHeader(header, &generation), Status::Ok);
    EXPECT_EQ(generation, 7U);

    std::string corrupt = header;
    corrupt[0] ^= 0x5a;
    EXPECT_EQ(decodeWalFileHeader(corrupt, &generation), Status::Corruption);
    EXPECT_EQ(decodeWalFileHeader(header.substr(0, 15), &generation), Status::Corruption);
}

TEST(WalCodec, RecordRoundTripAndMultipleRecords) {
    std::string buffer;
    for (const auto type : {WalRecordType::HardState, WalRecordType::LogBatch,
                            WalRecordType::SnapshotBase}) {
        const std::string payload = std::string("payload\nul\0", 11);
        buffer += encodeWalRecord(type, payload);
    }

    std::size_t offset = 0;
    for (const auto expected : {WalRecordType::HardState, WalRecordType::LogBatch,
                                WalRecordType::SnapshotBase}) {
        WalRecordType type = WalRecordType::HardState;
        std::string payload;
        std::size_t consumed = 0;
        ASSERT_EQ(decodeWalRecord(std::string_view(buffer).substr(offset), &type, &payload,
                                  &consumed),
                  Status::Ok);
        EXPECT_EQ(type, expected);
        EXPECT_EQ(payload, std::string("payload\nul\0", 11));
        offset += consumed;
    }
    EXPECT_EQ(offset, buffer.size());
}

TEST(WalCodec, RejectsLengthComplementCrcAndTypeCorruption) {
    const std::string record = encodeWalRecord(WalRecordType::LogBatch, "hello world");

    auto expectCorrupt = [&record](std::size_t index) {
        std::string corrupt = record;
        corrupt[index] ^= 0xff;
        WalRecordType type = WalRecordType::HardState;
        std::string payload;
        std::size_t consumed = 0;
        EXPECT_EQ(decodeWalRecord(corrupt, &type, &payload, &consumed), Status::Corruption)
            << "index=" << index;
    };

    expectCorrupt(0);   // length
    expectCorrupt(4);   // ~length
    expectCorrupt(8);   // crc
    expectCorrupt(12);  // type
    expectCorrupt(13);  // payload
    expectCorrupt(record.size() - 1);

    WalRecordType type = WalRecordType::HardState;
    std::string payload;
    std::size_t consumed = 0;
    EXPECT_EQ(decodeWalRecord(record.substr(0, record.size() - 1), &type, &payload, &consumed),
              Status::Corruption);
}

TEST(Manifest, RoundTripAndCorruption) {
    Manifest manifest;
    manifest.generation = 42;
    const std::string bytes = encodeManifest(manifest);
    ASSERT_EQ(bytes.size(), kManifestBytes);
    Manifest decoded;
    EXPECT_EQ(decodeManifest(bytes, &decoded), Status::Ok);
    EXPECT_EQ(decoded.generation, 42U);

    for (std::size_t i = 0; i < bytes.size(); ++i) {
        std::string corrupt = bytes;
        corrupt[i] ^= 0xff;
        Manifest ignored;
        EXPECT_EQ(decodeManifest(corrupt, &ignored), Status::Corruption) << "byte=" << i;
    }
}

TEST(SnapshotStore, RoundTripAndCorruption) {
    Snapshot snapshot;
    snapshot.meta = {11, 3};
    snapshot.data = std::string("snapshot\0bytes", 14);
    const std::string bytes = encodeSnapshotFile(5, snapshot);

    SnapshotFile decoded;
    ASSERT_EQ(decodeSnapshotFile(bytes, &decoded), Status::Ok);
    EXPECT_EQ(decoded.generation, 5U);
    EXPECT_EQ(decoded.snapshot.meta.lastIncludedIndex, 11U);
    EXPECT_EQ(decoded.snapshot.meta.lastIncludedTerm, 3U);
    EXPECT_EQ(decoded.snapshot.data, snapshot.data);

    for (std::size_t i = 0; i < bytes.size(); ++i) {
        std::string corrupt = bytes;
        corrupt[i] ^= 0xff;
        SnapshotFile ignored;
        EXPECT_EQ(decodeSnapshotFile(corrupt, &ignored), Status::Corruption) << "byte=" << i;
    }
}

}  // namespace
}  // namespace statekv
