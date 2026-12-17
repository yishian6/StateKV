/**
 * @file snapshot_store.cpp
 * @brief 实现单代快照文件的编码与校验。
 */

#include "statekv/storage/snapshot_store.h"

#include <cstring>
#include <limits>

#include "binary.h"
#include "statekv/common/crc32.h"

namespace statekv {
namespace {

constexpr char kMagic[4] = {'S', 'K', 'S', 'N'};

using storage_detail::getU32;
using storage_detail::getU64;
using storage_detail::putU32;
using storage_detail::putU64;

}  // namespace

std::string encodeSnapshotFile(std::uint64_t generation, const Snapshot& snapshot) {
    std::string out;
    out.reserve(kSnapshotHeaderBytes + snapshot.data.size() + kSnapshotTrailerBytes);
    out.append(kMagic, sizeof(kMagic));
    putU32(&out, kSnapshotFormatVersion);
    putU64(&out, generation);
    putU64(&out, snapshot.meta.lastIncludedIndex);
    putU64(&out, snapshot.meta.lastIncludedTerm);
    putU64(&out, snapshot.data.size());
    out.append(snapshot.data);
    putU32(&out, crc32(out));
    return out;
}

Status decodeSnapshotFile(std::string_view bytes, SnapshotFile* file) {
    if (bytes.size() < kSnapshotHeaderBytes + kSnapshotTrailerBytes ||
        std::memcmp(bytes.data(), kMagic, sizeof(kMagic)) != 0 ||
        getU32(bytes, 4) != kSnapshotFormatVersion) {
        return Status::Corruption;
    }
    const std::uint64_t generation = getU64(bytes, 8);
    const std::uint64_t index = getU64(bytes, 16);
    const std::uint64_t term = getU64(bytes, 24);
    const std::uint64_t dataSize = getU64(bytes, 32);
    if (dataSize > kMaxSnapshotFileBytes ||
        dataSize > static_cast<std::uint64_t>(std::numeric_limits<std::size_t>::max()) ||
        kSnapshotHeaderBytes + static_cast<std::size_t>(dataSize) + kSnapshotTrailerBytes !=
            bytes.size()) {
        return Status::Corruption;
    }
    const std::size_t crcOffset = bytes.size() - kSnapshotTrailerBytes;
    if (crc32(bytes.substr(0, crcOffset)) != getU32(bytes, crcOffset)) {
        return Status::Corruption;
    }
    file->generation = generation;
    file->snapshot.meta = {index, term};
    file->snapshot.data.assign(bytes.substr(kSnapshotHeaderBytes,
                                            static_cast<std::size_t>(dataSize)));
    return Status::Ok;
}

}  // namespace statekv
