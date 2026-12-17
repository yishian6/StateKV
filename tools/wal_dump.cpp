/**
 * @file wal_dump.cpp
 * @brief 离线打印 manifest、snapshot 与 WAL 记录，不修改数据目录。
 */

#include <cstdint>
#include <fstream>
#include <iostream>
#include <iterator>
#include <string>
#include <string_view>

#include "statekv/storage/manifest.h"
#include "statekv/storage/snapshot_store.h"
#include "statekv/storage/wal_codec.h"
#include "wal.pb.h"

namespace {

std::string readFile(const std::string& path) {
    std::ifstream input(path, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
}

std::string join(const std::string& dir, const std::string& name) {
    return dir.empty() ? name : (dir.back() == '/' ? dir + name : dir + "/" + name);
}

int fail(const std::string& message) {
    std::cerr << "wal_dump: " << message << "\n";
    return 1;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "用法: statekv-wal-dump <data_dir>\n";
        return 2;
    }
    const std::string dir = argv[1];

    statekv::Manifest manifest;
    const std::string manifestBytes = readFile(join(dir, "manifest"));
    if (manifestBytes.empty()) {
        return fail("无法读取 manifest 或文件为空");
    }
    if (statekv::decodeManifest(manifestBytes, &manifest) != statekv::Status::Ok) {
        return fail("manifest 格式或 CRC 错误");
    }
    std::cout << "manifest: generation=" << manifest.generation << "\n";

    if (manifest.generation > 0) {
        const std::string snapshotBytes = readFile(join(dir, "snapshot." +
                                                                 std::to_string(manifest.generation)));
        statekv::SnapshotFile snapshot;
        if (statekv::decodeSnapshotFile(snapshotBytes, &snapshot) != statekv::Status::Ok ||
            snapshot.generation != manifest.generation) {
            return fail("snapshot 格式、generation 或 CRC 错误");
        }
        std::cout << "snapshot: generation=" << snapshot.generation
                  << " lastIncludedIndex=" << snapshot.snapshot.meta.lastIncludedIndex
                  << " lastIncludedTerm=" << snapshot.snapshot.meta.lastIncludedTerm
                  << " dataBytes=" << snapshot.snapshot.data.size() << "\n";
    } else {
        std::cout << "snapshot: none (generation 0)\n";
    }

    const std::string walBytes = readFile(join(dir, "wal." + std::to_string(manifest.generation)));
    if (walBytes.empty()) {
        return fail("无法读取 WAL 或文件为空");
    }
    std::uint64_t generation = 0;
    if (statekv::decodeWalFileHeader(
            std::string_view(walBytes).substr(0, statekv::kWALFileHeaderBytes), &generation) !=
            statekv::Status::Ok ||
        generation != manifest.generation) {
        return fail("WAL 文件头格式或 generation 错误");
    }
    std::cout << "wal: generation=" << generation << "\n";

    std::size_t offset = statekv::kWALFileHeaderBytes;
    int record = 0;
    while (offset < walBytes.size()) {
        statekv::WalRecordType type;
        std::string payload;
        std::size_t consumed = 0;
        const statekv::Status status =
            statekv::decodeWalRecord(std::string_view(walBytes).substr(offset), &type, &payload,
                                     &consumed);
        if (status != statekv::Status::Ok) {
            return fail("WAL 记录损坏，offset=" + std::to_string(offset));
        }
        std::cout << "record[" << record << "] offset=" << offset
                  << " type=" << static_cast<int>(type) << " payloadBytes=" << payload.size();
        if (type == statekv::WalRecordType::HardState) {
            statekv::proto::WalHardState message;
            if (!message.ParseFromString(payload)) {
                return fail("HardState 载荷解析失败");
            }
            std::cout << " term=" << message.current_term()
                      << " votedFor=" << message.voted_for();
        } else if (type == statekv::WalRecordType::LogBatch) {
            statekv::proto::WalLogBatch message;
            if (!message.ParseFromString(payload)) {
                return fail("LogBatch 载荷解析失败");
            }
            std::cout << " truncateFrom=" << message.truncate_from()
                      << " entries=" << message.entries_size();
            if (message.entries_size() > 0) {
                std::cout << " firstIndex=" << message.entries(0).index()
                          << " lastIndex=" << message.entries(message.entries_size() - 1).index();
            }
        } else if (type == statekv::WalRecordType::SnapshotBase) {
            statekv::proto::WalSnapshotBase message;
            if (!message.ParseFromString(payload)) {
                return fail("SnapshotBase 载荷解析失败");
            }
            std::cout << " lastIncludedIndex=" << message.last_included_index()
                      << " lastIncludedTerm=" << message.last_included_term();
        }
        std::cout << "\n";
        offset += consumed;
        ++record;
    }
    std::cout << "records=" << record << "\n";
    return 0;
}
