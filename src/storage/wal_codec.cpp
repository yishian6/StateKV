/**
 * @file wal_codec.cpp
 * @brief 实现 WAL 文件头与记录帧的编解码。
 */

#include "statekv/storage/wal_codec.h"

#include <cstring>
#include <limits>

#include "binary.h"
#include "statekv/common/crc32.h"

namespace statekv {
namespace {

constexpr char kMagic[4] = {'S', 'K', 'W', 'L'};

using storage_detail::getU32;
using storage_detail::getU64;
using storage_detail::putU32;
using storage_detail::putU64;

bool knownType(WalRecordType type) {
    return type == WalRecordType::HardState || type == WalRecordType::LogBatch ||
           type == WalRecordType::SnapshotBase;
}

}  // namespace

std::string encodeWalFileHeader(std::uint64_t generation) {
    std::string out;
    out.reserve(kWALFileHeaderBytes);
    out.append(kMagic, sizeof(kMagic));
    putU32(&out, kWALFormatVersion);
    putU64(&out, generation);
    return out;
}

Status decodeWalFileHeader(std::string_view bytes, std::uint64_t* generation) {
    if (bytes.size() != kWALFileHeaderBytes) {
        return Status::Corruption;
    }
    if (std::memcmp(bytes.data(), kMagic, sizeof(kMagic)) != 0 ||
        getU32(bytes, 4) != kWALFormatVersion) {
        return Status::Corruption;
    }
    *generation = getU64(bytes, 8);
    return Status::Ok;
}

namespace {

std::uint32_t recordCrc(WalRecordType type, std::string_view payload) {
    std::string input;
    input.reserve(1 + payload.size());
    input.push_back(static_cast<char>(type));
    input.append(payload.data(), payload.size());
    return crc32(input);
}

}  // namespace

std::string encodeWalRecord(WalRecordType type, std::string_view payload) {
    const auto length = static_cast<std::uint32_t>(payload.size());
    const std::uint32_t checksum = recordCrc(type, payload);

    std::string out;
    out.reserve(kWALRecordHeaderBytes + payload.size());
    putU32(&out, length);
    putU32(&out, ~length);
    putU32(&out, checksum);
    out.push_back(static_cast<char>(type));
    out.append(payload.data(), payload.size());
    return out;
}

Status decodeWalRecordHeader(std::string_view header, WalRecordHeader* out) {
    if (header.size() != kWALRecordHeaderBytes) {
        return Status::Corruption;
    }
    const std::uint32_t length = getU32(header, 0);
    if (getU32(header, 4) != ~length || length > kMaxWalRecordBytes) {
        return Status::Corruption;
    }
    const auto type = static_cast<WalRecordType>(static_cast<unsigned char>(header[12]));
    if (!knownType(type)) {
        return Status::Corruption;
    }
    out->payloadLength = length;
    out->checksum = getU32(header, 8);
    out->type = type;
    return Status::Ok;
}

Status verifyWalRecord(const WalRecordHeader& header, std::string_view payload) {
    if (payload.size() != header.payloadLength) {
        return Status::Corruption;
    }
    return recordCrc(header.type, payload) == header.checksum ? Status::Ok : Status::Corruption;
}

Status decodeWalRecord(std::string_view bytes, WalRecordType* type, std::string* payload,
                       std::size_t* consumed) {
    if (bytes.size() < kWALRecordHeaderBytes) {
        return Status::Corruption;
    }
    WalRecordHeader header;
    Status status = decodeWalRecordHeader(bytes.substr(0, kWALRecordHeaderBytes), &header);
    if (status != Status::Ok) {
        return status;
    }
    const std::size_t total = kWALRecordHeaderBytes + header.payloadLength;
    if (bytes.size() < total) {
        return Status::Corruption;
    }
    status = verifyWalRecord(header, bytes.substr(kWALRecordHeaderBytes, header.payloadLength));
    if (status != Status::Ok) {
        return status;
    }
    *type = header.type;
    payload->assign(bytes.substr(kWALRecordHeaderBytes, header.payloadLength));
    *consumed = total;
    return Status::Ok;
}

}  // namespace statekv
