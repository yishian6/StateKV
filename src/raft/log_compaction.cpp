#include "log_compaction.h"

#include <cstring>
#include <libnuraft/nuraft.hxx>
#include <rocksdb/write_batch.h>
#include "snapshot.pb.h"

namespace statekv {
namespace {
using Result = StatusOr<SnapshotBoundary>;

bool encode(const SnapshotBoundary& b, std::string& bytes) {
    v4::WalBoundary record;
    record.set_index(b.index);
    record.set_term(b.term);
    record.set_config_index(b.config_index);
    record.set_config(b.config);
    record.set_prefix(b.prefix.data(), b.prefix.size());
    return record.SerializeToString(&bytes);
}

template<typename Record>
Result decode(const Record& r, Term term) {
    SnapshotBoundary b{r.index(), r.term(), r.config_index(), r.config(), {}};
    if (!b.index || !term || b.term != term || !b.config_index || b.config_index > b.index ||
        b.config.empty() || b.config.size() > 1024 * 1024 || r.prefix().size() != b.prefix.size())
        return Result(Status::Corruption);
    std::memcpy(b.prefix.data(), r.prefix().data(), b.prefix.size());
    return Result(std::move(b));
}
}  // namespace

StatusOr<SnapshotBoundary> loadLogBoundary(rocksdb::DB& meta, Index index, Term term) {
    std::string bytes;
    for (const auto* key : {"compact_base", "compact_previous"}) {
        const auto status = meta.Get(rocksdb::ReadOptions(), key, &bytes);
        if (status.IsNotFound()) continue;
        if (!status.ok()) return Result(Status::Unavailable);
        v4::WalBoundary record;
        if (!record.ParseFromString(bytes)) return Result(Status::Corruption);
        if (record.index() == index) return decode(record, term);
    }
    const auto status = meta.Get(rocksdb::ReadOptions(), "installed", &bytes);
    if (status.IsNotFound() && !index && !term) return Result(SnapshotBoundary{});
    if (!status.ok()) return Result(status.IsNotFound() ? Status::Corruption : Status::Unavailable);
    v4::SnapshotManifest m;
    if (!m.ParseFromString(bytes) || m.index() != index) return Result(Status::Corruption);
    return decode(m, term);
}

bool advanceBoundary(SnapshotBoundary& b, Index index, Term term, std::uint16_t type,
                     const std::string& payload) {
    if (index != b.index + 1 || !term || term < b.term) return false;
    std::string command;
    if (type == nuraft::app_log) {
        try {
            auto data = nuraft::buffer::alloc(payload.size());
            std::memcpy(data->data_begin(), payload.data(), payload.size());
            nuraft::buffer_serializer serializer(*data);
            command = serializer.get_str();
            if (serializer.pos() != data->size()) return false;
        } catch (const std::exception&) {
            return false;
        }
    } else if (type == nuraft::conf) {
        b.config_index = index;
        b.config = payload;
    } else {
        return false;
    }
    b.index = index;
    b.term = term;
    return KVStateMachine::extendPrefix(b.prefix, index, term, type == nuraft::conf,
                                        type == nuraft::conf ? payload : command);
}

Status prepareLogCompaction(rocksdb::DB& meta, const SegmentedWal& wal, Index through,
                            const SnapshotBoundary& published) {
    const Index first = wal.startIndex();
    if (through < first || through >= published.index || published.index >= wal.nextIndex())
        return Status::StaleRequest;
    const auto term = wal.termAt(first - 1);
    if (term.status() != Status::Ok) return term.status();
    auto previous = loadLogBoundary(meta, first - 1, term.value());
    if (previous.status() != Status::Ok) return previous.status();
    SnapshotBoundary scan = previous.value();
    std::string next;
    for (Index i = first; i <= published.index;) {
        auto block = wal.entries(i, published.index + 1, true);
        if (block.status() != Status::Ok) return block.status();
        for (const auto& r : block.value()) {
            if (!advanceBoundary(scan, i, r.term, r.type, r.payload)) return Status::Corruption;
            if (i == through && !encode(scan, next)) return Status::Unavailable;
            ++i;
        }
    }
    if (scan.term != published.term || scan.config_index != published.config_index ||
        scan.config != published.config || scan.prefix != published.prefix)
        return Status::Corruption;

    // 在 WAL 发布前同步保留新旧两个起点，崩溃重开只按实际清单选择。
    rocksdb::WriteBatch batch;
    std::string old;
    if (previous.value().index) {
        if (!encode(previous.value(), old) || !batch.Put("compact_previous", old).ok())
            return Status::Unavailable;
    } else if (!batch.Delete("compact_previous").ok()) return Status::Unavailable;
    rocksdb::WriteOptions sync;
    sync.sync = true;
    if (!batch.Put("compact_base", next).ok() || !meta.Write(sync, &batch).ok())
        return Status::Unavailable;
    return Status::Ok;
}
}  // namespace statekv
