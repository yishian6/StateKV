/**
 * @file binary.h
 * @brief 存储格式共用的 little-endian 整数编码。
 */

#pragma once

#include <cstdint>
#include <string>
#include <string_view>

namespace statekv {
namespace storage_detail {

inline void putU32(std::string* out, std::uint32_t value) {
    for (int shift = 0; shift < 32; shift += 8) {
        out->push_back(static_cast<char>((value >> static_cast<unsigned>(shift)) & 0xffU));
    }
}

inline void putU64(std::string* out, std::uint64_t value) {
    for (int shift = 0; shift < 64; shift += 8) {
        out->push_back(static_cast<char>((value >> static_cast<unsigned>(shift)) & 0xffU));
    }
}

inline std::uint32_t getU32(std::string_view bytes, std::size_t offset) {
    std::uint32_t value = 0;
    for (int i = 0; i < 4; ++i) {
        value |= static_cast<std::uint32_t>(static_cast<unsigned char>(bytes[offset + i]))
                 << static_cast<unsigned>(i * 8);
    }
    return value;
}

inline std::uint64_t getU64(std::string_view bytes, std::size_t offset) {
    std::uint64_t value = 0;
    for (int i = 0; i < 8; ++i) {
        value |= static_cast<std::uint64_t>(static_cast<unsigned char>(bytes[offset + i]))
                 << static_cast<unsigned>(i * 8);
    }
    return value;
}

}  // namespace storage_detail
}  // namespace statekv
