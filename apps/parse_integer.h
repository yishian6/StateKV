#pragma once

#include <charconv>
#include <string_view>

namespace statekv {

/// 拒绝部分解析、溢出和空值，避免把带尾缀的参数当作有效配置。
template <typename Integer>
bool parseInteger(std::string_view token, Integer& value) {
    if (token.empty()) return false;
    const auto end = token.data() + token.size();
    const auto parsed = std::from_chars(token.data(), end, value);
    return parsed.ec == std::errc{} && parsed.ptr == end;
}

}  // namespace statekv
