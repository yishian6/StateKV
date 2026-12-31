/**
 * @file segmented_wal.cpp
 * @brief 实现 MANIFEST 驱动的分段 WAL、记录校验、冲突重写与启动恢复。
 */

#include "wal/segmented_wal.h"

#include <algorithm>
#include <atomic>
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <deque>
#include <exception>
#include <filesystem>
#include <limits>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include "statekv/common/crc32c.h"
#include "statekv/common/unique_fd.h"

namespace statekv {
namespace {

constexpr std::uint32_t kSegmentMagic = 0x31474553U;
constexpr std::uint32_t kRecordMagic = 0x31434552U;
constexpr std::uint32_t kManifestMagic = 0x314E414DU;
constexpr std::uint16_t kFormatVersion = 2;
constexpr std::size_t kSegmentHeaderSize = 28;
constexpr std::size_t kRecordHeaderSize = 36;
constexpr std::size_t kRecordPrefixSize = 28;
constexpr std::uint32_t kMaxPayloadBytes = 16U * 1024U * 1024U;
constexpr std::uint32_t kMaxSegmentCount = 1000000U;
constexpr std::size_t kMaxManifestBytes = 8U * 1024U * 1024U;

struct SegmentInfo {
    std::uint64_t file_id = 0;
    std::uint64_t base_index = 0;
    std::uint64_t sealed_length = 0;
};

struct Manifest {
    std::uint16_t version = kFormatVersion;
    std::uint64_t generation = 0;
    std::string cluster_id;
    std::uint64_t node_id = 0;
    std::uint64_t base_index = 0;
    std::uint64_t base_term = 0;
    std::uint64_t next_file_id = 0;
    std::uint64_t active_file_id = 0;
    std::vector<SegmentInfo> segments;
};

struct RecordLocation {
    std::uint64_t file_id = 0;
    std::uint64_t offset = 0;
    std::uint32_t payload_len = 0;
    Term term = 0;
};

struct RecordHeader {
    std::uint16_t type = 0;
    std::uint64_t index = 0;
    std::uint64_t term = 0;
    std::uint32_t payload_len = 0;
    std::uint32_t crc = 0;
};

void appendU16(std::string& out, std::uint16_t value) {
    out.push_back(static_cast<char>(value & 0xffU));
    out.push_back(static_cast<char>((value >> 8) & 0xffU));
}

void appendU32(std::string& out, std::uint32_t value) {
    for (int byte = 0; byte < 4; ++byte) {
        out.push_back(static_cast<char>(value & 0xffU));
        value >>= 8;
    }
}

void appendU64(std::string& out, std::uint64_t value) {
    for (int byte = 0; byte < 8; ++byte) {
        out.push_back(static_cast<char>(value & 0xffU));
        value >>= 8;
    }
}

bool readU16(std::string_view bytes, std::size_t& offset, std::uint16_t& value) {
    if (offset > bytes.size() || bytes.size() - offset < 2) {
        return false;
    }
    value = static_cast<std::uint16_t>(static_cast<unsigned char>(bytes[offset])) |
            (static_cast<std::uint16_t>(static_cast<unsigned char>(bytes[offset + 1])) << 8);
    offset += 2;
    return true;
}

bool readU32(std::string_view bytes, std::size_t& offset, std::uint32_t& value) {
    if (offset > bytes.size() || bytes.size() - offset < 4) {
        return false;
    }
    value = 0;
    for (int byte = 0; byte < 4; ++byte) {
        value |= static_cast<std::uint32_t>(
                     static_cast<unsigned char>(bytes[offset + byte]))
                 << (8 * byte);
    }
    offset += 4;
    return true;
}

bool readU64(std::string_view bytes, std::size_t& offset, std::uint64_t& value) {
    if (offset > bytes.size() || bytes.size() - offset < 8) {
        return false;
    }
    value = 0;
    for (int byte = 0; byte < 8; ++byte) {
        value |= static_cast<std::uint64_t>(
                     static_cast<unsigned char>(bytes[offset + byte]))
                 << (8 * byte);
    }
    offset += 8;
    return true;
}

std::string segmentPath(const std::filesystem::path& directory, std::uint64_t file_id) {
    return (directory / ("wal-" + std::to_string(file_id) + ".seg")).string();
}

std::string manifestPath(const std::filesystem::path& directory) {
    return (directory / "MANIFEST").string();
}

std::string manifestTempPath(const std::filesystem::path& directory) {
    return (directory / "MANIFEST.tmp").string();
}

bool preadAll(int fd, std::uint64_t offset, void* data, std::size_t size) {
    auto* target = static_cast<char*>(data);
    std::size_t read = 0;
    while (read < size) {
        const auto result =
            ::pread(fd, target + read, size - read, static_cast<off_t>(offset + read));
        if (result < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        if (result == 0) {
            return false;
        }
        read += static_cast<std::size_t>(result);
    }
    return true;
}

bool pwriteAll(int fd, std::uint64_t offset, const void* data, std::size_t size) {
    const auto* source = static_cast<const char*>(data);
    std::size_t written = 0;
    while (written < size) {
        const auto result =
            ::pwrite(fd, source + written, size - written, static_cast<off_t>(offset + written));
        if (result < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        if (result == 0) {
            return false;
        }
        written += static_cast<std::size_t>(result);
    }
    return true;
}

bool writeAll(int fd, const void* data, std::size_t size) {
    const auto* source = static_cast<const char*>(data);
    std::size_t written = 0;
    while (written < size) {
        const auto result = ::write(fd, source + written, size - written);
        if (result < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        if (result == 0) {
            return false;
        }
        written += static_cast<std::size_t>(result);
    }
    return true;
}

bool fileSize(int fd, std::uint64_t& size) {
    struct stat info {};
    if (::fstat(fd, &info) != 0 || info.st_size < 0) {
        return false;
    }
    size = static_cast<std::uint64_t>(info.st_size);
    return true;
}

bool fsyncDirectory(const std::filesystem::path& directory) {
    const UniqueFd fd(::open(directory.c_str(), O_RDONLY | O_DIRECTORY));
    if (!fd) {
        return false;
    }
    return ::fsync(fd.get()) == 0;
}

bool readFile(const std::string& path, std::size_t max_size, std::string& content) {
    const UniqueFd fd(::open(path.c_str(), O_RDONLY));
    if (!fd) {
        return false;
    }
    std::uint64_t size = 0;
    if (!fileSize(fd.get(), size) || size > max_size) {
        return false;
    }
    content.resize(static_cast<std::size_t>(size));
    return content.empty() || preadAll(fd.get(), 0, &content[0], content.size());
}

std::string encodeSegmentHeader(std::uint64_t file_id, std::uint64_t base_index) {
    std::string prefix;
    appendU32(prefix, kSegmentMagic);
    appendU16(prefix, kFormatVersion);
    appendU16(prefix, 0);
    appendU64(prefix, file_id);
    appendU64(prefix, base_index);
    auto header = prefix;
    appendU32(header, crc32c(prefix));
    return header;
}

bool decodeSegmentHeader(std::string_view bytes, std::uint64_t expected_file_id,
                         std::uint64_t& base_index) {
    if (bytes.size() != kSegmentHeaderSize) {
        return false;
    }
    std::size_t offset = 0;
    std::uint32_t magic = 0;
    std::uint16_t version = 0;
    std::uint16_t reserved = 0;
    std::uint64_t file_id = 0;
    std::uint32_t crc = 0;
    if (!readU32(bytes, offset, magic) || !readU16(bytes, offset, version) ||
        !readU16(bytes, offset, reserved) || !readU64(bytes, offset, file_id) ||
        !readU64(bytes, offset, base_index) || !readU32(bytes, offset, crc) ||
        magic != kSegmentMagic || version != kFormatVersion || reserved != 0 ||
        file_id != expected_file_id || crc32c(bytes.substr(0, 24)) != crc) {
        return false;
    }
    return true;
}

template <typename Record>
bool appendEncodedRecord(const Record& entry, Index index, std::string& out) {
    if (entry.payload.size() > kMaxPayloadBytes ||
        entry.payload.size() > std::numeric_limits<std::uint32_t>::max()) {
        return false;
    }
    std::string header;
    appendU32(header, kRecordMagic);
    appendU16(header, kFormatVersion);
    appendU16(header, entry.type);
    appendU64(header, index);
    appendU64(header, entry.term);
    appendU32(header, static_cast<std::uint32_t>(entry.payload.size()));
    const auto crc = crc32cExtend(crc32c(header), entry.payload);
    appendU32(header, crc);
    // 恢复时必须能在正文不完整时独立验证长度字段。
    appendU32(header, crc32c(header));
    out.append(header);
    out.append(entry.payload);
    return true;
}

bool decodeRecordHeader(std::string_view header, RecordHeader& result) {
    if (header.size() != kRecordHeaderSize) {
        return false;
    }
    std::size_t offset = 0;
    std::uint32_t magic = 0;
    std::uint16_t version = 0;
    std::uint32_t header_crc = 0;
    if (!readU32(header, offset, magic) || !readU16(header, offset, version) ||
        !readU16(header, offset, result.type) || !readU64(header, offset, result.index) ||
        !readU64(header, offset, result.term) || !readU32(header, offset, result.payload_len) ||
        !readU32(header, offset, result.crc) || !readU32(header, offset, header_crc) ||
        crc32c(header.substr(0, kRecordHeaderSize - sizeof(header_crc))) != header_crc ||
        magic != kRecordMagic ||
        version != kFormatVersion || result.payload_len > kMaxPayloadBytes) {
        return false;
    }
    return true;
}

bool verifyRecordCrc(std::string_view header, std::string_view payload,
                     std::uint32_t stored_crc) {
    return crc32cExtend(crc32c(header.substr(0, kRecordPrefixSize)), payload) == stored_crc;
}

std::string encodeManifest(const Manifest& manifest) {
    std::string out;
    appendU32(out, kManifestMagic);
    appendU16(out, manifest.version);
    appendU16(out, 0);
    appendU64(out, manifest.generation);
    appendU32(out, static_cast<std::uint32_t>(manifest.cluster_id.size()));
    out.append(manifest.cluster_id);
    appendU64(out, manifest.node_id);
    appendU64(out, manifest.base_index);
    appendU64(out, manifest.base_term);
    appendU64(out, manifest.next_file_id);
    appendU64(out, manifest.active_file_id);
    appendU32(out, static_cast<std::uint32_t>(manifest.segments.size()));
    for (const auto& segment : manifest.segments) {
        appendU64(out, segment.file_id);
        appendU64(out, segment.base_index);
        appendU64(out, segment.sealed_length);
    }
    appendU32(out, crc32c(out));
    return out;
}

bool decodeManifest(std::string_view bytes, Manifest& manifest) {
    if (bytes.size() < 4 + 4) {
        return false;
    }
    std::size_t crc_offset = bytes.size() - 4;
    std::size_t crc_read = crc_offset;
    std::uint32_t stored_crc = 0;
    if (!readU32(bytes, crc_read, stored_crc) || crc32c(bytes.substr(0, crc_offset)) != stored_crc) {
        return false;
    }

    std::size_t offset = 0;
    std::uint32_t magic = 0;
    std::uint16_t version = 0;
    std::uint16_t reserved = 0;
    std::uint32_t cluster_size = 0;
    if (!readU32(bytes, offset, magic) || !readU16(bytes, offset, version) ||
        !readU16(bytes, offset, reserved) || magic != kManifestMagic || version != kFormatVersion ||
        reserved != 0 || !readU64(bytes, offset, manifest.generation) ||
        !readU32(bytes, offset, cluster_size) || cluster_size > 256 ||
        bytes.size() - offset < cluster_size) {
        return false;
    }
    manifest.cluster_id.assign(bytes.data() + offset, cluster_size);
    offset += cluster_size;
    if (!readU64(bytes, offset, manifest.node_id) || !readU64(bytes, offset, manifest.base_index) ||
        !readU64(bytes, offset, manifest.base_term) ||
        !readU64(bytes, offset, manifest.next_file_id) ||
        !readU64(bytes, offset, manifest.active_file_id)) {
        return false;
    }
    std::uint32_t segment_count = 0;
    if (!readU32(bytes, offset, segment_count) || segment_count == 0 ||
        segment_count > kMaxSegmentCount || offset > bytes.size() - 4 ||
        bytes.size() - 4 - offset != static_cast<std::size_t>(segment_count) * 24U) {
        return false;
    }
    manifest.segments.clear();
    manifest.segments.reserve(segment_count);
    for (std::uint32_t index = 0; index < segment_count; ++index) {
        SegmentInfo segment;
        if (!readU64(bytes, offset, segment.file_id) ||
            !readU64(bytes, offset, segment.base_index) ||
            !readU64(bytes, offset, segment.sealed_length)) {
            return false;
        }
        manifest.segments.push_back(segment);
    }
    return offset == crc_offset;
}

}  // namespace

struct SegmentedWal::Impl {
    Options options;
    std::filesystem::path directory;
    mutable std::mutex mutex;
    // 写者先持 mutex，再短暂持 index_mutex 发布索引。元数据读者只取后者。
    mutable std::mutex index_mutex;
    std::atomic<bool> failed{false};
    std::uint64_t generation = 0;
    std::string cluster_id;
    std::uint64_t node_id = 0;
    std::uint64_t base_index = 0;
    std::uint64_t base_term = 0;
    std::uint64_t next_file_id = 0;
    std::vector<SegmentInfo> segments;
    std::uint64_t active_file_id = 0;
    UniqueFd active_fd;
    std::uint64_t active_offset = 0;
    bool active_has_records = false;
    std::deque<RecordLocation> records;

    // 未发布段不属于任何 MANIFEST。滚段、覆盖和安装都会推进 generation，
    // 只有同代纯追加允许沿用这份副本。
    struct Prepared {
        Index through;
        std::uint64_t generation, id, offset;
        UniqueFd fd;
        std::deque<RecordLocation> locations;
    };
    std::unique_ptr<Prepared> prepared;

    explicit Impl(Options wal_options)
        : options(std::move(wal_options)),
          directory(options.directory),
          cluster_id(options.cluster_id),
          node_id(options.node_id) {}

    Index startIndexLocked() const { return static_cast<Index>(base_index + 1); }

    Index nextIndexLocked() const {
        return static_cast<Index>(base_index + 1 + records.size());
    }

    Status failLocked(Status status) {
        if (!failed) {
            failed = true;
            if (options.on_failure) {
                options.on_failure();
            }
        }
        return status;
    }

    Manifest currentManifestLocked() const {
        Manifest manifest;
        manifest.generation = generation;
        manifest.cluster_id = cluster_id;
        manifest.node_id = node_id;
        manifest.base_index = base_index;
        manifest.base_term = base_term;
        manifest.next_file_id = next_file_id;
        manifest.active_file_id = active_file_id;
        manifest.segments = segments;
        return manifest;
    }

    Status publishManifest(const Manifest& manifest) {
        const std::string encoded = encodeManifest(manifest);
        const std::string temp = manifestTempPath(directory);
        const std::string final_path = manifestPath(directory);
        const UniqueFd fd(::open(temp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644));
        if (!fd) {
            return Status::Unavailable;
        }
        if (!writeAll(fd.get(), encoded.data(), encoded.size()) || ::fsync(fd.get()) != 0) {
            ::unlink(temp.c_str());
            return Status::Unavailable;
        }
        if (::rename(temp.c_str(), final_path.c_str()) != 0) {
            ::unlink(temp.c_str());
            return Status::Unavailable;
        }
        if (!fsyncDirectory(directory)) {
            return Status::Unavailable;
        }
        return Status::Ok;
    }

    Status createSegmentFile(std::uint64_t file_id, std::uint64_t base, UniqueFd& fd,
                             std::uint64_t& offset) {
        const std::string path = segmentPath(directory, file_id);
        fd = UniqueFd(::open(path.c_str(), O_CREAT | O_EXCL | O_RDWR, 0644));
        if (!fd) {
            return Status::Unavailable;
        }
        const std::string header = encodeSegmentHeader(file_id, base);
        if (!pwriteAll(fd.get(), 0, header.data(), header.size())) {
            return Status::Unavailable;
        }
        offset = header.size();
        return Status::Ok;
    }

    Status loadOneSegment(const SegmentInfo& segment, bool active, std::uint64_t& expected_next,
                          std::deque<RecordLocation>& parsed, std::uint64_t& good_end,
                          bool& truncated, bool& has_records) {
        const std::string path = segmentPath(directory, segment.file_id);
        std::size_t offset = 0;
        const auto corrupt = [&](const char* reason) {
            std::fprintf(stderr, "WAL recovery refused: file=%s offset=%zu expected_index=%llu (%s)\n",
                         path.c_str(), offset, static_cast<unsigned long long>(expected_next), reason);
            return Status::Corruption;
        };
        const UniqueFd fd(::open(path.c_str(), O_RDONLY));
        if (!fd) {
            return corrupt("missing segment");
        }
        std::uint64_t size = 0;
        if (!fileSize(fd.get(), size) || size < kSegmentHeaderSize) {
            return corrupt("invalid segment size");
        }
        if (!active && size != segment.sealed_length) {
            return corrupt("sealed length mismatch");
        }
        const std::uint64_t end = active ? size : segment.sealed_length;
        std::string header(kSegmentHeaderSize, '\0');
        if (!preadAll(fd.get(), 0, &header[0], header.size())) {
            return Status::Unavailable;
        }
        std::uint64_t header_base = 0;
        if (!decodeSegmentHeader(header, segment.file_id, header_base) ||
            header_base != segment.base_index || header_base != expected_next) {
            return corrupt("segment header or base index");
        }

        offset = kSegmentHeaderSize;
        truncated = false;
        has_records = false;
        while (static_cast<std::uint64_t>(offset) < end) {
            const std::uint64_t remaining = end - static_cast<std::uint64_t>(offset);
            if (remaining < kRecordHeaderSize) {
                if (!active) {
                    return corrupt("short sealed record header");
                }
                truncated = true;
                break;
            }
            std::string record_header(kRecordHeaderSize, '\0');
            if (!preadAll(fd.get(), offset, &record_header[0], record_header.size())) {
                return Status::Unavailable;
            }
            RecordHeader parsed_header;
            if (!decodeRecordHeader(record_header, parsed_header) ||
                parsed_header.index != expected_next) {
                return corrupt("record header or index gap");
            }
            const std::uint64_t total = kRecordHeaderSize + parsed_header.payload_len;
            if (total > remaining) {
                if (!active) {
                    return corrupt("short sealed payload");
                }
                truncated = true;
                break;
            }
            std::string payload(parsed_header.payload_len, '\0');
            if (!payload.empty() &&
                !preadAll(fd.get(), offset + kRecordHeaderSize, &payload[0], payload.size())) {
                return Status::Unavailable;
            }
            if (!verifyRecordCrc(record_header, payload, parsed_header.crc)) {
                return corrupt("record CRC32C");
            }
            if (options.verify_record &&
                !options.verify_record(expected_next, parsed_header.term, parsed_header.type, payload)) {
                return corrupt("state_db prefix mismatch");
            }
            parsed.push_back(RecordLocation{segment.file_id,
                                            static_cast<std::uint64_t>(offset),
                                            parsed_header.payload_len, parsed_header.term});
            ++expected_next;
            has_records = true;
            offset += static_cast<std::size_t>(total);
        }
        if (!active && static_cast<std::uint64_t>(offset) != end) {
            return corrupt("sealed boundary");
        }
        if (!active && !has_records) {
            return corrupt("empty sealed segment");
        }
        if (active && expected_next <= options.protected_index) {
            return corrupt("protected prefix missing");
        }
        if (active && truncated) {
            const UniqueFd writable(::open(path.c_str(), O_RDWR));
            if (!writable ||
                ::ftruncate(writable.get(), static_cast<off_t>(offset)) != 0 ||
                ::fsync(writable.get()) != 0) {
                return Status::Unavailable;
            }
        }
        good_end = static_cast<std::uint64_t>(offset);
        return Status::Ok;
    }

    Status loadExisting() {
        std::string encoded;
        if (!readFile(manifestPath(directory), kMaxManifestBytes, encoded)) {
            return Status::Corruption;
        }
        Manifest manifest;
        if (!decodeManifest(encoded, manifest)) {
            return Status::Corruption;
        }
        if (manifest.cluster_id != cluster_id || manifest.node_id != node_id ||
            manifest.generation == 0 || manifest.segments.empty() ||
            manifest.active_file_id != manifest.segments.back().file_id ||
            manifest.segments.back().sealed_length != 0 ||
            manifest.next_file_id <= manifest.active_file_id) {
            return Status::Corruption;
        }
        std::vector<std::uint64_t> ids;
        for (const auto& segment : manifest.segments) {
            if (segment.file_id == 0 || segment.base_index == 0 ||
                segment.file_id >= manifest.next_file_id) {
                return Status::Corruption;
            }
            ids.push_back(segment.file_id);
        }
        std::sort(ids.begin(), ids.end());
        if (std::adjacent_find(ids.begin(), ids.end()) != ids.end()) {
            return Status::Corruption;
        }

        if (options.verify_base && !options.verify_base(manifest.base_index, manifest.base_term))
            return Status::Corruption;
        std::deque<RecordLocation> parsed;
        std::uint64_t expected_next = manifest.base_index + 1;
        bool active_has_records_value = false;
        std::uint64_t active_good_end = kSegmentHeaderSize;
        for (std::size_t index = 0; index < manifest.segments.size(); ++index) {
            const auto& segment = manifest.segments[index];
            const bool active = index + 1 == manifest.segments.size();
            std::uint64_t good_end = 0;
            bool truncated = false;
            bool has_records = false;
            const auto status = loadOneSegment(segment, active, expected_next, parsed, good_end,
                                               truncated, has_records);
            if (status != Status::Ok) {
                return status;
            }
            if (active) {
                active_good_end = good_end;
                active_has_records_value = has_records;
            }
        }
        if (expected_next != manifest.base_index + 1 + parsed.size()) {
            return Status::Corruption;
        }

        generation = manifest.generation;
        base_index = manifest.base_index;
        base_term = manifest.base_term;
        next_file_id = manifest.next_file_id;
        segments = manifest.segments;
        active_file_id = manifest.active_file_id;
        records = std::move(parsed);
        active_offset = active_good_end;
        active_has_records = active_has_records_value;

        std::uint64_t max_file_id = 0;
        std::error_code error;
        for (std::filesystem::directory_iterator it(directory, error), end;
             !error && it != end; it.increment(error)) {
            const std::string name = it->path().filename().string();
            if (name.rfind("wal-", 0) == 0 && name.size() >= 9 &&
                name.compare(name.size() - 4, 4, ".seg") == 0) {
                try {
                    const std::uint64_t id =
                        std::stoull(name.substr(4, name.size() - 8));
                    if (id > max_file_id) {
                        max_file_id = id;
                    }
                } catch (const std::exception&) {
                }
            }
        }
        if (error) {
            return Status::Unavailable;
        }
        if (max_file_id >= next_file_id) {
            next_file_id = max_file_id + 1;
        }

        active_fd = UniqueFd(::open(segmentPath(directory, active_file_id).c_str(), O_RDWR));
        if (!active_fd) {
            return Status::Unavailable;
        }
        return Status::Ok;
    }

    Status createNew() {
        generation = 1;
        base_index = 0;
        base_term = 0;
        next_file_id = 2;
        UniqueFd fd;
        std::uint64_t offset = 0;
        const auto created = createSegmentFile(1, 1, fd, offset);
        if (created != Status::Ok) {
            return created;
        }
        if (::fsync(fd.get()) != 0 || !fsyncDirectory(directory)) {
            ::unlink(segmentPath(directory, 1).c_str());
            return Status::Unavailable;
        }
        Manifest manifest;
        manifest.generation = generation;
        manifest.cluster_id = cluster_id;
        manifest.node_id = node_id;
        manifest.base_index = base_index;
        manifest.base_term = base_term;
        manifest.next_file_id = next_file_id;
        manifest.active_file_id = 1;
        manifest.segments.push_back(SegmentInfo{1, 1, 0});
        const auto published = publishManifest(manifest);
        if (published != Status::Ok) {
            return published;
        }
        segments = manifest.segments;
        active_file_id = 1;
        active_fd = std::move(fd);
        active_offset = offset;
        active_has_records = false;
        return Status::Ok;
    }

    Status initialize() {
        if (options.directory.empty() || options.cluster_id.empty() || options.node_id == 0 ||
            options.segment_size == 0) {
            return Status::InvalidRequest;
        }
        std::error_code error;
        std::filesystem::create_directories(directory, error);
        if (error) {
            return Status::Unavailable;
        }
        const bool has_manifest = std::filesystem::exists(manifestPath(directory), error);
        if (error) {
            return Status::Unavailable;
        }
        if (has_manifest) {
            return loadExisting();
        }
        std::filesystem::directory_iterator iterator(directory, error);
        if (error) {
            return Status::Unavailable;
        }
        if (iterator != std::filesystem::directory_iterator()) {
            return Status::Corruption;
        }
        return createNew();
    }

    // 范围由持锁调用方校验。只使用已建立的索引定位，磁盘长度不能决定分配量。
    Status readRangeLocked(Index begin, Index end, std::vector<WalRecord>& out,
                           bool one_block = false) const {
        return readBlocks(records, startIndexLocked(), begin, end, one_block, &out, nullptr, -1);
    }

    // 普通读取返回解码记录，后台复制则原样写入已经逐条校验的块。
    Status readBlocks(const std::deque<RecordLocation>& locations, Index first_index,
                      Index begin, Index end, bool one_block, std::vector<WalRecord>* out,
                      Prepared* draft, int pinned) const {
        const auto at = [&](Index i) -> const RecordLocation& {
            return locations[static_cast<std::size_t>(i - first_index)];
        };
        std::string bytes;
        while (begin < end) {
            const auto& first = at(begin);
            Index limit = begin;
            std::size_t size = 0;
            while (limit < end) {
                const auto& loc = at(limit);
                const auto length = kRecordHeaderSize + loc.payload_len;
                if (loc.file_id != first.file_id || (size && size + length > kGroupBytes))
                    break;
                if (loc.offset != first.offset + size) return Status::Corruption;
                size += length;
                ++limit;
            }
            UniqueFd fd;
            if (!draft) {
                fd.reset(::open(segmentPath(directory, first.file_id).c_str(), O_RDONLY));
                if (!fd) return Status::Unavailable;
            }
            bytes.resize(size);
            if (!preadAll(draft ? pinned : fd.get(), first.offset, bytes.data(), size))
                return Status::Unavailable;
            std::string_view remaining(bytes);
            for (; begin < limit; ++begin) {
                const auto& loc = at(begin);
                const auto header = remaining.substr(0, kRecordHeaderSize);
                const auto payload = remaining.substr(kRecordHeaderSize, loc.payload_len);
                RecordHeader parsed;
                if (!decodeRecordHeader(header, parsed) || parsed.index != begin ||
                    parsed.term != loc.term || parsed.payload_len != loc.payload_len ||
                    !verifyRecordCrc(header, payload, parsed.crc)) return Status::Corruption;
                if (out) out->push_back({begin, parsed.term, parsed.type, std::string(payload)});
                remaining.remove_prefix(kRecordHeaderSize + loc.payload_len);
            }
            if (draft) {
                if (!pwriteAll(draft->fd.get(), draft->offset, bytes.data(), size))
                    return Status::Unavailable;
                draft->offset += size;
            }
            if (one_block) break;
        }
        return Status::Ok;
    }

    Status discardPreparedLocked() {
        auto old = std::move(prepared);
        if (old && ::unlink(segmentPath(directory, old->id).c_str()) != 0 && errno != ENOENT)
            return failLocked(Status::Unavailable);
        return Status::Ok;
    }

    Status prepareCompact(Index through) {
        std::unique_lock<std::mutex> lock(mutex);
        if (failed || discardPreparedLocked() != Status::Ok) return Status::Unavailable;
        const auto end = nextIndexLocked();
        if (segments.size() != 1 || through <= base_index || through >= end - 1)
            return Status::Ok;
        // 固定旧段 inode 和索引副本。追加只写 end 之后，换代即使删除旧文件，
        // 也不会让后台读取混入另一代的数据。预留文件号避免与前台滚段冲突。
        UniqueFd pinned(::open(segmentPath(directory, active_file_id).c_str(), O_RDONLY | O_CLOEXEC));
        if (!pinned) return failLocked(Status::Unavailable);
        auto draft = std::make_unique<Prepared>();
        draft->through = through;
        draft->generation = generation;
        draft->id = next_file_id++;
        draft->locations.assign(records.begin() + (through - base_index), records.end());
        lock.unlock();

        auto status = createSegmentFile(draft->id, through + 1, draft->fd, draft->offset);
        if (status == Status::Ok)
            status = readBlocks(draft->locations, through + 1, through + 1, end,
                                false, nullptr, draft.get(), pinned.get());
        if (status == Status::Ok && ::fsync(draft->fd.get()) != 0) status = Status::Unavailable;
        if (status != Status::Ok) {
            lock.lock();
            return failLocked(status);
        }
        const auto shift = draft->locations.front().offset - kSegmentHeaderSize;
        for (auto& loc : draft->locations) {
            loc.file_id = draft->id;
            loc.offset -= shift;
        }
        lock.lock();
        if (failed || discardPreparedLocked() != Status::Ok) return Status::Unavailable;
        prepared = std::move(draft);
        return prepared->generation == generation ? Status::Ok : discardPreparedLocked();
    }

    Status publishNewGenerationLocked(const std::vector<WalRecord>& source,
                                      std::uint64_t new_base, std::uint64_t new_base_term,
                                      std::vector<SegmentInfo>& new_segments,
                                      UniqueFd& new_active_fd, std::uint64_t& new_active_id,
                                      std::uint64_t& new_active_offset,
                                      bool& new_active_has_records,
                                      std::deque<RecordLocation>& new_records,
                                      std::uint64_t& allocated_next_file_id, Prepared* draft) {
        if (source.empty() && !draft) {
            const std::uint64_t first_id = allocated_next_file_id;
            UniqueFd fd;
            std::uint64_t offset = 0;
            const auto status = createSegmentFile(first_id, new_base + 1, fd, offset);
            if (status != Status::Ok) {
                return failLocked(status);
            }
            if (::fsync(fd.get()) != 0 || !fsyncDirectory(directory)) {
                ::unlink(segmentPath(directory, first_id).c_str());
                return failLocked(Status::Unavailable);
            }
            new_segments.push_back(SegmentInfo{first_id, new_base + 1, 0});
            new_active_fd = std::move(fd);
            new_active_id = first_id;
            new_active_offset = offset;
            new_active_has_records = false;
            allocated_next_file_id = first_id + 1;
        } else {
            UniqueFd current_fd;
            std::uint64_t current_id = 0;
            std::uint64_t current_base = 0;
            std::uint64_t current_offset = 0;
            bool current_has_records = false;
            if (draft) {
                current_fd = std::move(draft->fd);
                current_id = draft->id;
                current_base = new_base + 1;
                current_offset = draft->offset;
                current_has_records = true;
                new_records.swap(draft->locations);
            }
            // current_offset 包含缓冲中的记录。切段和发布前必须先写清缓冲。
            std::string pending;
            const auto writePending = [&] {
                if (pending.empty()) return true;
                if (!pwriteAll(current_fd.get(), current_offset - pending.size(),
                               pending.data(), pending.size())) return false;
                pending.clear();
                return true;
            };
            Index expected = new_base + 1 + new_records.size();
            for (const auto& record : source) {
                if (record.index != expected) {
                    if (current_fd) {
                        ::unlink(segmentPath(directory, current_id).c_str());
                    }
                    return failLocked(Status::Corruption);
                }
                if (record.payload.size() > kMaxPayloadBytes)
                    return failLocked(Status::Corruption);
                const auto size = kRecordHeaderSize + record.payload.size();
                const bool need_new = !current_fd ||
                    (current_has_records && current_offset + size > options.segment_size);
                if ((need_new || pending.size() + size > kGroupBytes) && !writePending())
                    return failLocked(Status::Unavailable);
                if (need_new) {
                    if (current_fd) {
                        if (::fsync(current_fd.get()) != 0) {
                            return failLocked(Status::Unavailable);
                        }
                        new_segments.push_back(
                            SegmentInfo{current_id, current_base, current_offset});
                        current_fd.reset();
                    }
                    current_id = allocated_next_file_id++;
                    current_base = record.index;
                    const auto status =
                        createSegmentFile(current_id, current_base, current_fd, current_offset);
                    if (status != Status::Ok) {
                        return failLocked(status);
                    }
                    current_has_records = false;
                }
                if (!appendEncodedRecord(record, record.index, pending))
                    return failLocked(Status::Corruption);
                new_records.push_back(RecordLocation{current_id, current_offset,
                                                     static_cast<std::uint32_t>(
                                                         record.payload.size()),
                                                     record.term});
                current_offset += size;
                current_has_records = true;
                ++expected;
            }
            if (!writePending() || (!source.empty() && ::fsync(current_fd.get()) != 0)) {
                return failLocked(Status::Unavailable);
            }
            new_segments.push_back(SegmentInfo{current_id, current_base, 0});
            new_active_fd = std::move(current_fd);
            new_active_id = current_id;
            new_active_offset = current_offset;
            new_active_has_records = current_has_records;
        }
        if (!fsyncDirectory(directory)) {
            return failLocked(Status::Unavailable);
        }
        Manifest manifest;
        manifest.generation = generation + 1;
        manifest.cluster_id = cluster_id;
        manifest.node_id = node_id;
        manifest.base_index = new_base;
        manifest.base_term = new_base_term;
        manifest.next_file_id = allocated_next_file_id;
        manifest.active_file_id = new_active_id;
        manifest.segments = new_segments;
        const auto published = publishManifest(manifest);
        if (published != Status::Ok) {
            return failLocked(published);
        }
        return Status::Ok;
    }

    Status rewriteGenerationLocked(const std::vector<WalRecord>& source,
                                   std::uint64_t new_base, std::uint64_t new_base_term,
                                   Prepared* draft = nullptr) {
        std::vector<SegmentInfo> new_segments;
        UniqueFd new_active_fd;
        std::uint64_t new_active_id = 0;
        std::uint64_t new_active_offset = 0;
        bool new_active_has_records = false;
        std::deque<RecordLocation> new_records;
        std::uint64_t allocated_next = next_file_id;
        const auto status = publishNewGenerationLocked(
            source, new_base, new_base_term, new_segments, new_active_fd, new_active_id,
            new_active_offset, new_active_has_records, new_records, allocated_next, draft);
        if (status != Status::Ok) {
            return status;
        }

        std::vector<std::uint64_t> old_ids;
        for (const auto& segment : segments) {
            old_ids.push_back(segment.file_id);
        }
        generation += 1;
        {
            std::lock_guard<std::mutex> publish(index_mutex);
            base_index = new_base;
            base_term = new_base_term;
            records.swap(new_records);
        }
        next_file_id = allocated_next;
        segments = std::move(new_segments);
        active_file_id = new_active_id;
        active_fd = std::move(new_active_fd);
        active_offset = new_active_offset;
        active_has_records = new_active_has_records;

        std::vector<std::uint64_t> new_ids;
        for (const auto& segment : segments) {
            new_ids.push_back(segment.file_id);
        }
        for (const auto id : old_ids) {
            if (std::find(new_ids.begin(), new_ids.end(), id) == new_ids.end()) {
                if (::unlink(segmentPath(directory, id).c_str()) != 0 && errno != ENOENT) {
                    return failLocked(Status::Unavailable);
                }
            }
        }
        return Status::Ok;
    }

    // 调用时旧段中所有记录均已同步，MANIFEST 可以安全引用其封口长度。
    Status rollLocked(Index index) {
        const std::uint64_t new_id = next_file_id;
        UniqueFd new_fd;
        std::uint64_t new_offset = 0;
        const auto created = createSegmentFile(new_id, index, new_fd, new_offset);
        if (created != Status::Ok) {
            return failLocked(created);
        }
        if (::fsync(new_fd.get()) != 0 || !fsyncDirectory(directory)) {
            ::unlink(segmentPath(directory, new_id).c_str());
            return failLocked(Status::Unavailable);
        }
        Manifest manifest = currentManifestLocked();
        manifest.generation += 1;
        manifest.next_file_id = new_id + 1;
        manifest.active_file_id = new_id;
        for (auto& segment : manifest.segments) {
            if (segment.file_id == active_file_id) {
                segment.sealed_length = active_offset;
            }
        }
        manifest.segments.push_back(SegmentInfo{new_id, index, 0});
        const auto published = publishManifest(manifest);
        if (published != Status::Ok) {
            return failLocked(published);
        }
        segments = std::move(manifest.segments);
        generation = manifest.generation;
        next_file_id = manifest.next_file_id;
        active_file_id = new_id;
        active_fd = std::move(new_fd);
        active_offset = new_offset;
        active_has_records = false;
        return Status::Ok;
    }

    Status appendLocked(const WalEntry* entries, std::size_t count, Index* assigned_index) {
        if (failed) return Status::Unavailable;
        const Index first = nextIndexLocked();
        if (count > std::numeric_limits<Index>::max() - first)
            return failLocked(Status::InvalidRequest);

        std::array<RecordLocation, SegmentedWal::kGroupEntries> pending;
        std::string bytes;
        for (std::size_t begin = 0; begin < count;) {
            const auto recordSize = [&](std::size_t i) {
                return kRecordHeaderSize + entries[i].payload.size();
            };
            if (active_has_records && (active_offset >= options.segment_size ||
                recordSize(begin) > options.segment_size - active_offset)) {
                const auto status = rollLocked(first + begin);
                if (status != Status::Ok) return status;
            }
            // 空段允许单条超出段目标大小，后续记录必须放入新段。
            const auto space = options.segment_size > active_offset ?
                options.segment_size - active_offset : 0;
            std::size_t end = begin + 1;
            auto size = recordSize(begin);
            while (end < count && size < space && recordSize(end) <= space - size) {
                size += recordSize(end++);
            }
            bytes.clear();
            bytes.reserve(size);
            for (auto i = begin; i < end; ++i) {
                if (!appendEncodedRecord(entries[i], first + i, bytes))
                    return failLocked(Status::InvalidRequest);
            }
            if (!pwriteAll(active_fd.get(), active_offset, bytes.data(), bytes.size()) ||
                ::fdatasync(active_fd.get()) != 0) {
                return failLocked(Status::Unavailable);
            }
            // 切段后仍保留旧的可见尾，整批同步完再一次发布。
            for (auto i = begin; i < end; ++i) {
                pending[i] = RecordLocation{active_file_id, active_offset,
                    static_cast<std::uint32_t>(entries[i].payload.size()), entries[i].term};
                active_offset += recordSize(i);
            }
            active_has_records = true;
            begin = end;
        }
        {
            std::lock_guard<std::mutex> publish(index_mutex);
            for (std::size_t i = 0; i < count; ++i) records.push_back(pending[i]);
        }
        if (assigned_index) *assigned_index = first;
        return Status::Ok;
    }

    Status replaceSuffixLocked(Index index, const std::vector<WalEntry>& batch) {
        if (failed) {
            return Status::Unavailable;
        }
        if (index < startIndexLocked() || index > nextIndexLocked() ||
            batch.empty() || batch.size() > std::numeric_limits<Index>::max() - index) {
            return Status::InvalidRequest;
        }
        for (const auto& entry : batch) {
            if (entry.payload.size() > kMaxPayloadBytes) return Status::InvalidRequest;
        }
        std::vector<WalRecord> replacement;
        replacement.reserve(static_cast<std::size_t>(index - startIndexLocked()) + batch.size());
        const auto status = readRangeLocked(startIndexLocked(), index, replacement);
        if (status != Status::Ok) return failLocked(status);
        for (const auto& entry : batch) {
            replacement.push_back({index++, entry.term, entry.type, entry.payload});
        }
        return rewriteGenerationLocked(replacement, base_index, base_term);
    }

    Status compactLocked(Index last_index) {
        if (failed) {
            return Status::Unavailable;
        }
        if (last_index <= base_index) {
            return Status::Ok;
        }
        std::uint64_t new_base_term = 0;
        if (last_index < nextIndexLocked() && last_index >= startIndexLocked()) {
            new_base_term =
                records[static_cast<std::size_t>(last_index - startIndexLocked())].term;
        }
        if (prepared && (prepared->generation != generation || prepared->through != last_index)) {
            if (discardPreparedLocked() != Status::Ok) return Status::Unavailable;
        }
        // 同代内只有追加。切换前补齐预写之后的尾部，仍走统一的文件同步、
        // 目录同步和 MANIFEST 原子发布路径。发布失败时不得删除可能已生效的段。
        auto draft = std::move(prepared);
        if (draft) {
            // 预写与发布相隔一个回调，拒绝发布路径已丢失、替换或长度异常的段。
            struct stat file{}, path{};
            if (::fstat(draft->fd.get(), &file) ||
                ::lstat(segmentPath(directory, draft->id).c_str(), &path))
                return failLocked(Status::Unavailable);
            if (file.st_dev != path.st_dev || file.st_ino != path.st_ino ||
                static_cast<std::uint64_t>(file.st_size) != draft->offset)
                return failLocked(Status::Corruption);
        }
        std::vector<WalRecord> retained;
        const Index first = last_index + 1 + (draft ? draft->locations.size() : 0);
        if (first < nextIndexLocked()) {
            const Index begin = first > startIndexLocked() ? first : startIndexLocked();
            retained.reserve(static_cast<std::size_t>(nextIndexLocked() - begin));
            const auto status = readRangeLocked(begin, nextIndexLocked(), retained);
            if (status != Status::Ok) return failLocked(status);
        }
        return rewriteGenerationLocked(retained, last_index, new_base_term, draft.get());
    }

    Status flushLocked() {
        if (failed) {
            return Status::Unavailable;
        }
        if (!active_fd || ::fdatasync(active_fd.get()) != 0) {
            return failLocked(Status::Unavailable);
        }
        return Status::Ok;
    }
};

SegmentedWal::SegmentedWal(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

SegmentedWal::~SegmentedWal() = default;

StatusOr<std::unique_ptr<SegmentedWal>> SegmentedWal::open(Options options) {
    if (options.directory.empty() || options.cluster_id.empty() || options.node_id == 0 ||
        options.segment_size == 0) {
        return StatusOr<std::unique_ptr<SegmentedWal>>(Status::InvalidRequest);
    }
    auto impl = std::make_unique<Impl>(std::move(options));
    const auto status = impl->initialize();
    impl->options.verify_base = {};
    impl->options.verify_record = {};
    if (status != Status::Ok) {
        return StatusOr<std::unique_ptr<SegmentedWal>>(status);
    }
    return StatusOr<std::unique_ptr<SegmentedWal>>(
        std::unique_ptr<SegmentedWal>(new SegmentedWal(std::move(impl))));
}

Status SegmentedWal::append(const WalEntry& entry, Index* assigned_index) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->failed) return Status::Unavailable;
    if (entry.payload.size() > kMaxPayloadBytes) return impl_->failLocked(Status::InvalidRequest);
    return impl_->appendLocked(&entry, 1, assigned_index);
}

StatusOr<Index> SegmentedWal::appendBatch(const std::vector<WalEntry>& batch) {
    if (batch.empty() || batch.size() > kGroupEntries)
        return StatusOr<Index>(Status::InvalidRequest);
    std::size_t remaining = kGroupBytes;
    for (const auto& entry : batch) {
        if (entry.payload.size() > remaining) return StatusOr<Index>(Status::InvalidRequest);
        remaining -= entry.payload.size();
    }
    std::lock_guard<std::mutex> lock(impl_->mutex);
    Index first = 0;
    const auto status = impl_->appendLocked(batch.data(), batch.size(), &first);
    return status == Status::Ok ? StatusOr<Index>(first) : StatusOr<Index>(status);
}

Status SegmentedWal::writeAt(Index index, const WalEntry& entry) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->replaceSuffixLocked(index, {entry});
}

Status SegmentedWal::replaceSuffix(Index index, const std::vector<WalEntry>& batch) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->replaceSuffixLocked(index, batch);
}

Status SegmentedWal::prepareCompact(Index last_index) {
    return impl_->prepareCompact(last_index);
}

Status SegmentedWal::compact(Index last_index) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->compactLocked(last_index);
}

Status SegmentedWal::installSnapshotBoundary(Index index, Term term) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->failed) return Status::Unavailable;
    if (!index || !term || index >= std::numeric_limits<Index>::max() - 1 ||
        index < impl_->base_index || index < impl_->options.protected_index ||
        term < impl_->base_term) {
        return Status::InvalidRequest;
    }
    if (index == impl_->base_index) {
        return term == impl_->base_term ? Status::Ok : Status::InvalidRequest;
    }
    // 已应用或已保存配置的任期构成下界，跨尾跳跃也不能倒退。
    const Index protected_index = impl_->options.protected_index;
    if (protected_index > impl_->base_index) {
        if (protected_index >= impl_->nextIndexLocked()) return Status::InvalidRequest;
        const auto offset = static_cast<std::size_t>(protected_index - impl_->startIndexLocked());
        if (term < impl_->records[offset].term) return Status::InvalidRequest;
    }
    if (index < impl_->nextIndexLocked()) {
        const auto offset = static_cast<std::size_t>(index - impl_->startIndexLocked());
        if (impl_->records[offset].term == term) return impl_->compactLocked(index);
        if (index == impl_->options.protected_index) return Status::InvalidRequest;
    }
    return impl_->rewriteGenerationLocked({}, index, term);
}

Status SegmentedWal::flush() {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->flushLocked();
}

StatusOr<WalRecord> SegmentedWal::entryAt(Index index) const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->failed) {
        return StatusOr<WalRecord>(Status::Unavailable);
    }
    if (index < impl_->startIndexLocked() || index >= impl_->nextIndexLocked()) {
        return StatusOr<WalRecord>(Status::NotFound);
    }
    std::vector<WalRecord> result;
    const auto status = impl_->readRangeLocked(index, index + 1, result);
    if (status != Status::Ok) {
        return StatusOr<WalRecord>(impl_->failLocked(status));
    }
    return StatusOr<WalRecord>(std::move(result.front()));
}

StatusOr<Term> SegmentedWal::termAt(Index index, bool include_base) const {
    std::lock_guard<std::mutex> lock(impl_->index_mutex);
    if (impl_->failed) {
        return StatusOr<Term>(Status::Unavailable);
    }
    if (include_base && index == impl_->base_index) {
        return StatusOr<Term>(impl_->base_term);
    }
    if (index < impl_->startIndexLocked() || index >= impl_->nextIndexLocked()) {
        return StatusOr<Term>(Status::NotFound);
    }
    return StatusOr<Term>(
        impl_->records[static_cast<std::size_t>(index - impl_->startIndexLocked())].term);
}

StatusOr<std::vector<WalRecord>> SegmentedWal::entries(Index start, Index end, bool one_block) const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->failed) {
        return StatusOr<std::vector<WalRecord>>(Status::Unavailable);
    }
    if (start > end || start < impl_->startIndexLocked() || end > impl_->nextIndexLocked()) {
        return StatusOr<std::vector<WalRecord>>(Status::InvalidRequest);
    }
    std::vector<WalRecord> result;
    if (!one_block) result.reserve(static_cast<std::size_t>(end - start));
    const auto status = impl_->readRangeLocked(start, end, result, one_block);
    if (status != Status::Ok)
        return StatusOr<std::vector<WalRecord>>(impl_->failLocked(status));
    return StatusOr<std::vector<WalRecord>>(std::move(result));
}

Index SegmentedWal::startIndex() const {
    std::lock_guard<std::mutex> lock(impl_->index_mutex);
    return impl_->startIndexLocked();
}

Index SegmentedWal::nextIndex() const {
    std::lock_guard<std::mutex> lock(impl_->index_mutex);
    return impl_->nextIndexLocked();
}

std::size_t SegmentedWal::segmentCount() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->segments.size();
}

bool SegmentedWal::failed() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->failed;
}

}  // namespace statekv
