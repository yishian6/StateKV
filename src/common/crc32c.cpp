/**
 * @file crc32c.cpp
 * @brief 使用编译期查找表实现 CRC-32C（Castagnoli）。
 */

#include "statekv/common/crc32c.h"

#include <array>

namespace statekv {
namespace {

constexpr std::array<std::uint32_t, 256> makeTable() {
    std::array<std::uint32_t, 256> table{};
    for (std::uint32_t index = 0; index < table.size(); ++index) {
        std::uint32_t value = index;
        for (int bit = 0; bit < 8; ++bit) {
            value = (value >> 1) ^ ((value & 1U) ? 0x82f63b78U : 0U);
        }
        table[index] = value;
    }
    return table;
}

constexpr auto table = makeTable();

}  // namespace

std::uint32_t crc32cExtend(std::uint32_t state, std::string_view bytes) noexcept {
    std::uint32_t value = state ^ 0xffffffffU;
    for (const unsigned char byte : bytes) {
        value = (value >> 8) ^ table[(value ^ byte) & 0xffU];
    }
    return value ^ 0xffffffffU;
}

std::uint32_t crc32c(std::string_view bytes) noexcept { return crc32cExtend(0, bytes); }

}  // namespace statekv
