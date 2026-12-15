/**
 * @file manifest.cpp
 * @brief 实现 manifest 的固定长度编码与 CRC。
 */

#include "statekv/storage/manifest.h"

#include <cstring>

#include "binary.h"
#include "statekv/common/crc32.h"

namespace statekv {
namespace {

constexpr char kMagic[4] = {'S', 'K', 'M', 'F'};
constexpr std::size_t kCrcOffset = 16;

using storage_detail::getU32;
using storage_detail::getU64;
using storage_detail::putU32;
using storage_detail::putU64;

}  // namespace

std::string encodeManifest(const Manifest& manifest) {
    std::string out;
    out.reserve(kManifestBytes);
    out.append(kMagic, sizeof(kMagic));
    putU32(&out, kManifestFormatVersion);
    putU64(&out, manifest.generation);
    const std::uint32_t checksum = crc32(std::string_view(out.data(), kCrcOffset));
    putU32(&out, checksum);
    return out;
}

Status decodeManifest(std::string_view bytes, Manifest* manifest) {
    if (bytes.size() != kManifestBytes || std::memcmp(bytes.data(), kMagic, sizeof(kMagic)) != 0 ||
        getU32(bytes, 4) != kManifestFormatVersion) {
        return Status::Corruption;
    }
    if (crc32(bytes.substr(0, kCrcOffset)) != getU32(bytes, kCrcOffset)) {
        return Status::Corruption;
    }
    manifest->generation = getU64(bytes, 8);
    return Status::Ok;
}

}  // namespace statekv
