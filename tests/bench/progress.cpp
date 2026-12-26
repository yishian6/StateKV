// Only used between workloads. Never open the primary DB for writing.
#include <rocksdb/db.h>
#include <cstdint>
#include <iostream>
#include <memory>
#include <stdexcept>
#include "snapshot.pb.h"

namespace {
std::unique_ptr<rocksdb::DB> secondary(const std::string& db, const std::string& log) {
    rocksdb::Options options;
    options.max_open_files = -1;
    std::unique_ptr<rocksdb::DB> handle;
    const auto s = rocksdb::DB::OpenAsSecondary(options, db, log, &handle);
    if (!s.ok()) throw std::runtime_error(s.ToString());
    return handle;
}
}

int main(int argc, char** argv) try {
    if (argc != 3) return 2;
    const std::string root(argv[1]), logs(argv[2]);
    auto raft = secondary(root+"/raft_meta", logs+"/meta");
    std::string bytes, path = root+"/state_db";
    const auto status = raft->Get(rocksdb::ReadOptions(), "installed", &bytes);
    if (status.ok()) {
        statekv::v4::SnapshotManifest m;
        if (!m.ParseFromString(bytes) || m.generation().size() != 10 ||
            m.generation().compare(0,4,"gen-") || m.generation().find('/') != std::string::npos ||
            m.generation().find('\0') != std::string::npos) return 2;
        path = root+"/snapshots/"+m.generation()+"/work";
    } else if (!status.IsNotFound()) throw std::runtime_error(status.ToString());
    auto db = secondary(path, logs+"/data");
    const auto read = db->Get(rocksdb::ReadOptions(), std::string(1,0), &bytes);
    if (!read.ok() || bytes.size() < 53 || bytes[0] != 3) return 1;
    uint64_t index = 0;
    for (int i = 8; i > 0; --i) index = (index<<8) | static_cast<unsigned char>(bytes[i]);
    std::cout << index << '\n';
    return index ? 0 : 1;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
