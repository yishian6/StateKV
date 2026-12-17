/**
 * @file manifest.h
 * @brief 定义数据目录当前有效代际的编码与校验。
 */

#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include "statekv/common/status.h"

namespace statekv {

constexpr std::uint32_t kManifestFormatVersion = 1;
constexpr std::size_t kManifestBytes = 20;

/// 只记录当前有效代际；快照/WAL 文件各自携带 generation 供交叉校验。
struct Manifest {
    std::uint64_t generation = 0;
};

std::string encodeManifest(const Manifest& manifest);
Status decodeManifest(std::string_view bytes, Manifest* manifest);

}  // namespace statekv
