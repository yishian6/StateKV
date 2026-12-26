#pragma once

#include <rocksdb/db.h>
#include "snapshot.pb.h"
#include "snapshot_store.h"
#include "statekv/raft/raft_node.h"
#include "wal/segmented_wal.h"

namespace statekv {

// 调用方独占节点目录并暂停应用。候选代一经记录，必须继续安装或隔离节点。
class SnapshotInstall {
public:
    static Status prepare(rocksdb::DB& meta, const RaftNodeOptions& options,
                          const v4::SnapshotManifest& candidate, Index applied);
    // WAL 已经切换后，发布与意图完全一致的候选代。
    static Status finish(rocksdb::DB& meta, const RaftNodeOptions& options,
                         const v4::SnapshotManifest& candidate);
    static Status recover(rocksdb::DB& meta, const RaftNodeOptions& options,
                          SegmentedWal& wal);
    static StatusOr<v4::SnapshotManifest> active(rocksdb::DB& meta,
                                                 const RaftNodeOptions& options);
};

}  // namespace statekv
