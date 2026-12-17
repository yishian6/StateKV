/**
 * @file io.h
 * @brief 存储层内部使用的 POSIX I/O 辅助，集中处理 EINTR、短写与 fsync。
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "statekv/common/status.h"

namespace statekv {
namespace storage_detail {

/// @brief 写满整个缓冲区；遇到 EINTR 重试，短写继续。
Status writeAll(int fd, std::string_view bytes);

/**
 * @brief 从当前偏移读取最多 len 字节。
 * @param got 实际读取字节数。EOF 时返回 Ok 且 got < len；真实 I/O 错误返回 Unavailable。
 */
Status readExact(int fd, void* buffer, std::size_t len, std::size_t* got);

/// @brief fdatasync，EINTR 重试。
Status syncData(int fd);

/// @brief fsync 目录，确保 rename/unlink 持久化。
Status syncDirectory(int dirFd);

/// @brief 打开并 fsync 目录路径。
Status syncDirectory(const std::string& dir);

/// @brief 递归创建目录；已存在且为目录视为成功。
Status ensureDirectory(const std::string& dir);

/// @brief 删除文件；不存在视为成功。
Status removeFile(const std::string& path);

/// @brief 原子 rename；目标已存在时覆盖。
Status renamePath(const std::string& from, const std::string& to);

/// @brief 读取整个文件，超过 maxBytes 时返回 Corruption。
Status readFile(const std::string& path, std::size_t maxBytes, std::string* out);

/// @brief 创建/覆盖文件，写满后 fdatasync 再关闭。
Status writeFileSync(const std::string& path, std::string_view bytes);

std::string joinPath(const std::string& dir, const std::string& name);

}  // namespace storage_detail
}  // namespace statekv
