/**
 * @file crc32c.cpp
 * @brief 使用运行时指令检测和查表回退实现 CRC-32C（Castagnoli）。
 */

#include "statekv/common/crc32c.h"

#include <array>
#include <cstring>
#if defined(__x86_64__) && defined(__GNUC__)
#include <nmmintrin.h>
#endif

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

#if defined(__x86_64__) && defined(__GNUC__)
__attribute__((target("sse4.2")))
std::uint32_t hardwareExtend(std::uint32_t state, std::string_view bytes) noexcept {
    std::uint64_t value = state ^ 0xffffffffU;
    while (bytes.size() >= sizeof(std::uint64_t)) {
        std::uint64_t word;
        std::memcpy(&word, bytes.data(), sizeof word);
        value = _mm_crc32_u64(value, word);
        bytes.remove_prefix(sizeof word);
    }
    auto tail = static_cast<std::uint32_t>(value);
    for (const unsigned char byte : bytes) tail = _mm_crc32_u8(tail, byte);
    return tail ^ 0xffffffffU;
}
#endif

}  // namespace

std::uint32_t crc32cExtend(std::uint32_t state, std::string_view bytes) noexcept {
#if defined(__x86_64__) && defined(__GNUC__)
    if (__builtin_cpu_supports("sse4.2")) return hardwareExtend(state, bytes);
#endif
    std::uint32_t value = state ^ 0xffffffffU;
    for (const unsigned char byte : bytes) {
        value = (value >> 8) ^ table[(value ^ byte) & 0xffU];
    }
    return value ^ 0xffffffffU;
}

std::uint32_t crc32c(std::string_view bytes) noexcept { return crc32cExtend(0, bytes); }

}  // namespace statekv
