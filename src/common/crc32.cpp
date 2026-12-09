/**
 * @file crc32.cpp
 * @brief 使用编译期查找表计算 CRC-32。
 */

#include "statekv/common/crc32.h"

#include <array>

namespace statekv {
namespace {

constexpr std::array<std::uint32_t, 256> makeTable() {
    std::array<std::uint32_t, 256> table{};
    for (std::uint32_t i = 0; i < table.size(); ++i) {
        std::uint32_t value = i;
        for (int bit = 0; bit < 8; ++bit) {
            const auto polynomial = (value & 1U) ? 0xedb88320U : 0U;  // 反射形式的生成多项式。
            value = (value >> 1) ^ polynomial;
        }
        table[i] = value;
    }
    return table;
}

// 编译期生成映射表，运行时每个字节只需一次查表。
constexpr auto table = makeTable();

}  // namespace

std::uint32_t crc32(std::string_view bytes) noexcept {
    // ISO-HDLC 约定初值和最终异或值均为全 1。
    std::uint32_t value = 0xffffffffU;
    for (const unsigned char byte : bytes) {
        value = (value >> 8) ^ table[(value ^ byte) & 0xffU];
    }
    return value ^ 0xffffffffU;
}

}  // namespace statekv
