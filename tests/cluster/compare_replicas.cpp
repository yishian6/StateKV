// Offline only. Compare the complete v3 records, including cached replies and digests.
#include <rocksdb/db.h>
#include <cstdint>
#include <iostream>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include "snapshot.pb.h"

namespace {
using Records = std::map<std::string, std::string>;

std::unique_ptr<rocksdb::DB> openReadOnly(const std::string& path) {
    rocksdb::DB* raw = nullptr;
    const auto status = rocksdb::DB::OpenForReadOnly(rocksdb::Options(), path, &raw);
    if (!status.ok()) throw std::runtime_error(status.ToString());
    return std::unique_ptr<rocksdb::DB>(raw);
}

Records readReplica(const std::string& root, unsigned node) {
    auto meta = openReadOnly(root + "/raft_meta");
    std::string bytes;
    const rocksdb::ReadOptions options;
    const auto intent = meta->Get(options, "install", &bytes);
    if (!intent.ok() || bytes != "none") throw std::runtime_error("installation incomplete");
    auto path = root + "/state_db";
    const auto status = meta->Get(options, "installed", &bytes);
    if (status.ok()) {
        statekv::v4::SnapshotManifest m;
        if (!m.ParseFromString(bytes) || m.node() != node || m.cluster() != "statekv-test" ||
            m.generation().size() != 10 || m.generation().compare(0, 4, "gen-") ||
            m.generation().find_first_not_of("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ", 4)
                != std::string::npos) throw std::runtime_error("invalid installed generation");
        path = root + "/snapshots/" + m.generation() + "/work";
    } else if (!status.IsNotFound()) {
        throw std::runtime_error(status.ToString());
    }

    auto db = openReadOnly(path);
    Records records;
    std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(options));
    bool data = false, dedup = false;
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
        auto key = it->key().ToString();
        auto value = it->value().ToString();
        if (key.empty() || value.empty() || value.front() != 3)
            throw std::runtime_error("invalid v3 record");
        if (key == std::string(1, '\0')) {
            // v3: version, applied index, client count, prefix, node ID, cluster ID.
            if (value.size() < 53 || value.substr(53) != "statekv-test" ||
                value[49] != static_cast<char>(node) || value.substr(50, 3) != std::string(3, '\0'))
                throw std::runtime_error("unexpected identity");
            value.resize(49);
            std::uint64_t applied = 0;
            for (int i = 8; i > 0; --i)
                applied = (applied << 8) | static_cast<unsigned char>(value[i]);
            if (!applied) throw std::runtime_error("missing progress");
            std::cout << path << " applied=" << applied << '\n';
        } else if (key.front() == 1) data = true;
        else if (key.front() == 2) dedup = true;
        else throw std::runtime_error("unknown record");
        records.emplace(key, value);
    }
    if (!it->status().ok() || !data || !dedup || !records.count(std::string(1, '\0')))
        throw std::runtime_error("incomplete replica");
    return records;
}
}  // namespace

int main(int argc, char** argv) try {
    if (argc != 4) return 2;
    const auto first = readReplica(argv[1], 1);
    for (unsigned i = 2; i <= 3; ++i) {
        if (readReplica(argv[i], i) != first)
            throw std::runtime_error("replica progress, prefix, data or dedup mismatch");
    }
    return 0;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
