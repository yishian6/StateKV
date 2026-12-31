#pragma once

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <unistd.h>

namespace statekv {

/// 每次传入已完成字节数和剩余长度。只重试中断和短传输，提前 EOF 或零进展均失败。
template <typename Operation>
bool transferAll(std::size_t size, Operation operation) {
    std::size_t done = 0;
    while (done < size) {
        const auto n = operation(done, size - done);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        done += static_cast<std::size_t>(n);
    }
    return true;
}

inline bool preadAll(int fd, std::uint64_t offset, void* data, std::size_t size) {
    return transferAll(size, [&](std::size_t pos, std::size_t left) {
        return ::pread(fd, static_cast<char*>(data) + pos, left, offset + pos);
    });
}

inline bool pwriteAll(int fd, std::uint64_t offset, const void* data, std::size_t size) {
    return transferAll(size, [&](std::size_t pos, std::size_t left) {
        return ::pwrite(fd, static_cast<const char*>(data) + pos, left, offset + pos);
    });
}

inline bool writeAll(int fd, const void* data, std::size_t size) {
    return transferAll(size, [&](std::size_t pos, std::size_t left) {
        return ::write(fd, static_cast<const char*>(data) + pos, left);
    });
}

}  // namespace statekv
