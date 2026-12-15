/**
 * @file snapshot_store.h
 * @brief 定义单代快照文件的编码、校验与读取。
 */

#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include "statekv/common/status.h"
#include "statekv/raft/storage.h"

namespace statekv {

constexpr std::uint32_t kSnapshotFormatVersion = 1;
constexpr std::size_t kSnapshotHeaderBytes = 40;
constexpr std::size_t kSnapshotTrailerBytes = 4;
constexpr std::uint64_t kMaxSnapshotFileBytes = 64ULL * 1024ULL * 1024ULL;

/// snapshot.N 的完整内容。
struct SnapshotFile {
    std::uint64_t generation = 0;
    Snapshot snapshot;
};

std::string encodeSnapshotFile(std::uint64_t generation, const Snapshot& snapshot);

/// @brief 校验 magic/version/长度/CRC；generation 由调用方与 manifest 比对。
Status decodeSnapshotFile(std::string_view bytes, SnapshotFile* file);

}  // namespace statekv
