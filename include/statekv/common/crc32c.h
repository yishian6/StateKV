/**
 * @file crc32c.h
 * @brief 声明用于 WAL 完整性检查的 CRC-32C（Castagnoli）。
 */

#pragma once

#include <cstdint>
#include <string_view>

namespace statekv {

/** @brief 按 CRC-32C 计算，输入可包含 NUL 字节。 */
std::uint32_t crc32c(std::string_view bytes) noexcept;

/** @brief 从已有 CRC-32C 状态继续追加数据。初始状态传入 0。 */
std::uint32_t crc32cExtend(std::uint32_t state, std::string_view bytes) noexcept;

}  // namespace statekv
