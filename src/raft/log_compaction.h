#pragma once

#include <rocksdb/db.h>
#include "snapshot_store.h"
#include "wal/segmented_wal.h"

namespace statekv {

// 只在启动扫描或独占回收边界期间调用；允许并发追加后缀。索引、任期来自实际生效的 WAL 清单。
StatusOr<SnapshotBoundary> loadLogBoundary(rocksdb::DB& meta, Index index, Term term);
Status prepareLogCompaction(rocksdb::DB& meta, const SegmentedWal& wal, Index through,
                            const SnapshotBoundary& published);
bool advanceBoundary(SnapshotBoundary& boundary, Index index, Term term, std::uint16_t type,
                     const std::string& payload);

}  // namespace statekv
