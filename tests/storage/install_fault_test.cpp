// 每次仅执行一次安装或一次恢复。由 Python 启动新进程，禁止依赖析构刷盘。
#include <cerrno>
#include <cstdlib>
#include <string>

#include "raft/snapshot_install.h"
#include "raft/snapshot_stream.h"

namespace {
using namespace statekv;
thread_local std::string destination;
thread_local std::string mode;

std::string bytes(const nuraft::ptr<nuraft::buffer>& b) {
    return {reinterpret_cast<const char*>(b->data_begin()), b->size()};
}

int install(const RaftNodeOptions& node, KVStateMachine::Options local) {
    const auto& root = node.data_dir;
    auto config = nuraft::cs_new<nuraft::cluster_config>(1);
    for (const auto& m : node.members) {
        config->get_servers().push_back(nuraft::cs_new<nuraft::srv_config>(
            m.id, m.host + ":" + std::to_string(m.raft_port)));
    }
    const auto encoded = bytes(config->serialize());
    auto old = KVStateMachine::open(local);
    if (old.status() != Status::Ok ||
        old.value()->advanceAppliedIndex(1, 1, encoded) != Status::Ok) return 10;
    auto source = local;
    source.node_id = 2;
    source.db_path = root + "/source";
    auto machine = KVStateMachine::open(source);
    if (machine.status() != Status::Ok ||
        machine.value()->advanceAppliedIndex(1, 1, encoded) != Status::Ok ||
        machine.value()->advanceAppliedIndex(2, 2, encoded) != Status::Ok) return 11;
    SnapshotStore store(source.db_path, source.cluster_id, 2, *machine.value());
    if (store.publish({2, 2, 1, encoded, machine.value()->appliedPrefix()}) != Status::Ok)
        return 12;
    auto sender = SnapshotStream::sender(store);
    if (sender.status() != Status::Ok) return 13;
    source.db_path = root;
    SnapshotStream receiver(source, 1);
    nuraft::snapshot snapshot(2, 2, config);
    Index id = 0;
    bool last = false;
    while (!last) {
        nuraft::ptr<nuraft::buffer> data;
        if (sender.value()->read(snapshot, id, data, last) != Status::Ok ||
            receiver.save(snapshot, id, *data, id == 0, last) != Status::Ok) return 14;
    }
    auto candidate = receiver.stage(node.node_id);
    if (candidate.status() != Status::Ok) return 15;
    SegmentedWal::Options storage;
    storage.directory = root + "/raft_wal";
    storage.cluster_id = node.cluster_id;
    storage.node_id = node.node_id;
    auto wal = SegmentedWal::open(storage);
    if (wal.status() != Status::Ok ||
        wal.value()->append({1, nuraft::conf, encoded}) != Status::Ok) return 16;
    rocksdb::Options options;
    options.create_if_missing = true;
    std::unique_ptr<rocksdb::DB> meta;
    rocksdb::WriteOptions sync;
    sync.sync = true;
    if (!rocksdb::DB::Open(options, root + "/raft_meta", &meta).ok() ||
        !meta->Put(sync, "identity", "v1/1/test").ok() ||
        !meta->Put(sync, "config", encoded).ok() ||
        !meta->Put(sync, "state", bytes(nuraft::srv_state(7, 2, true, false).serialize())).ok() ||
        !meta->Put(sync, "install", "none").ok()) return 17;
    if (mode == "staged") std::_Exit(40);
    if (SnapshotInstall::prepare(*meta, node, candidate.value(), 1) != Status::Ok) return 18;
    if (mode == "intent") std::_Exit(41);
    if (wal.value()->installSnapshotBoundary(2, 2) != Status::Ok) return 19;
    if (mode == "wal") std::_Exit(42);
    destination = root + "/snapshots/MANIFEST";
    const auto result = SnapshotInstall::recover(*meta, node, *wal.value());
    if (mode == "error" && result == Status::Unavailable) std::_Exit(44);
    if (mode == "complete" && result == Status::Ok) std::_Exit(45);
    return 20;
}
}  // namespace

extern "C" int __real_rename(const char*, const char*);
extern "C" int __wrap_rename(const char* from, const char* to) {
    if (!destination.empty() && destination == to) {
        if (mode == "error") {
            errno = EIO;
            return -1;
        }
        if (mode == "manifest" && __real_rename(from, to) == 0) std::_Exit(43);
    }
    return __real_rename(from, to);
}

int main(int argc, char** argv) {
    if (argc != 3) return 2;
    mode = argv[2];
    RaftNodeOptions node;
    node.node_id = node.bootstrap_node_id = 1;
    node.cluster_id = "test";
    node.data_dir = argv[1];
    for (NodeId i = 1; i <= 3; ++i) node.members.push_back({i, "127.0.0.1", 7000 + i});
    KVStateMachine::Options local;
    local.node_id = 1;
    local.cluster_id = node.cluster_id;
    local.db_path = node.data_dir + "/state_db";
    if (mode != "old" && mode != "new") return install(node, local);
    auto path = RaftNode::recoverStatePath(node);
    if (path.status() != Status::Ok) return 21;
    local.db_path = path.value();
    local.require_existing = true;
    auto live = KVStateMachine::open(local);
    if (live.status() != Status::Ok) return 22;
    const bool installed = mode == "new";
    if (live.value()->appliedIndex() != (installed ? 2U : 1U)) return 23;
    SnapshotStore store(node.data_dir, node.cluster_id, node.node_id, *live.value());
    auto latest = store.loadLatest();
    if (!installed) return latest.status() == Status::NotFound ? 0 : 24;
    if (latest.status() != Status::Ok || latest.value().index != 2) return 25;
    // 同一边界再次离线发布必须在完整启动校验后以 Conflict 拒绝。
    return RaftNode::checkpointOffline(node, *live.value()) == Status::Conflict ? 0 : 26;
}
