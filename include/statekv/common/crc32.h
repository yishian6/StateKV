/**
 * @file crc32.h
 * @brief 声明用于数据完整性检查的 CRC-32。
 */

#pragma once

#include <cstdint>
#include <string_view>

namespace statekv {

/** @brief 按 CRC-32/ISO-HDLC 计算，输入可包含 NUL 字节。 */
std::uint32_t crc32(std::string_view bytes) noexcept;

}  // namespace statekv
