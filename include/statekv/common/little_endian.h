#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <type_traits>

namespace statekv {

/// 按持久化格式指定的固定宽度写入小端整数，不能依赖宿主机字节序。
template <typename UInt>
void appendLE(std::string& out, UInt value) {
    static_assert(std::is_unsigned_v<UInt>);
    char bytes[sizeof(UInt)];
    for (auto& byte : bytes) {
        byte = static_cast<char>(value & 0xffU);
        value >>= 8;
    }
    out.append(bytes, sizeof(bytes));
}

/// 读取目标类型宽度的整数。输入不足时保持游标和输出值不变。
template <typename UInt>
bool readLE(std::string_view bytes, std::size_t& offset, UInt& value) {
    static_assert(std::is_unsigned_v<UInt>);
    if (offset > bytes.size() || bytes.size() - offset < sizeof(UInt)) return false;

    value = 0;
    for (std::size_t i = 0; i < sizeof(UInt); ++i) {
        const auto byte = static_cast<unsigned char>(bytes[offset + i]);
        value |= static_cast<UInt>(byte) << (8 * i);
    }
    offset += sizeof(UInt);
    return true;
}

}  // namespace statekv
