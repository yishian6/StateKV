/**
 * @file wal_codec.h
 * @brief 定义 WAL 文件头、记录帧与 CRC 校验。
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include "statekv/common/status.h"

namespace statekv {

/// WAL 记录类型。数值写入磁盘，发布后不可复用。
enum class WalRecordType : std::uint8_t {
    Unspecified = 0,
    HardState = 1,
    LogBatch = 2,
    SnapshotBase = 3,
};

constexpr std::uint32_t kWALFormatVersion = 1;
constexpr std::size_t kWALFileHeaderBytes = 16;
constexpr std::size_t kWALRecordHeaderBytes = 13;
constexpr std::uint32_t kMaxWalRecordBytes = 64U * 1024U * 1024U;

/// @brief 编码 WAL 文件头：magic + version + generation。
std::string encodeWalFileHeader(std::uint64_t generation);

/// @brief 校验并解析文件头；generation 由调用方与 manifest 比对。
Status decodeWalFileHeader(std::string_view bytes, std::uint64_t* generation);

/**
 * @brief 编码单条记录帧。
 * @param payload 已编码的 protobuf 载荷。
 */
std::string encodeWalRecord(WalRecordType type, std::string_view payload);

/// 已解析但尚未校验 payload CRC 的记录头。
struct WalRecordHeader {
    std::uint32_t payloadLength = 0;
    std::uint32_t checksum = 0;
    WalRecordType type = WalRecordType::HardState;
};

/// @brief 解析并校验记录头：长度补码、最大长度、已知 type。
Status decodeWalRecordHeader(std::string_view header, WalRecordHeader* out);

/// @brief 按记录头校验 payload 的 CRC32（覆盖 type + payload）。
Status verifyWalRecord(const WalRecordHeader& header, std::string_view payload);

/**
 * @brief 解码一条或多条记录中的第一条。
 * @param consumed 返回本条记录占用的字节数，便于循环解析缓冲区。
 * @note 长度补码错误、长度超限、未知 type、CRC 错误都返回 Corruption。
 */
Status decodeWalRecord(std::string_view bytes, WalRecordType* type, std::string* payload,
                       std::size_t* consumed);

}  // namespace statekv
