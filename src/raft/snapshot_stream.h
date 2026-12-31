#pragma once

#include <memory>
#include <vector>
#include <libnuraft/nuraft.hxx>
#include "snapshot.pb.h"
#include "snapshot_store.h"

namespace statekv {

// 每次逻辑传输独占一个实例，由调用方串行驱动。发送端固定已验证的不可变代，
// 接收端只拥有新建的临时目录，任何时候销毁都不会影响正式清单。
class SnapshotStream {
public:
    /// 启动时只扫描一次文件。成功才交付与返回边界来自同一清单的发送器。
    static StatusOr<SnapshotBoundary> restore(const SnapshotStore& store,
                                              std::unique_ptr<SnapshotStream>& sender);
    /// WAL 恢复或发布结束后核对正式清单。清单丢失或被替换时禁止使用此发送器。
    Status confirmCurrent(const SnapshotStore& store) const;
    static StatusOr<std::unique_ptr<SnapshotStream>> sender(const SnapshotStore& store);
    /// 在状态机所有者线程发布自动快照，仅在清单持久化成功后构建该代发送器。
    static StatusOr<std::unique_ptr<SnapshotStream>> publishSender(
        SnapshotStore& store, const SnapshotBoundary& boundary, SnapshotTimings& timings);
    /// 完成已冻结的自动快照；不得与另一代发布或安装并行。
    static StatusOr<std::unique_ptr<SnapshotStream>> finishSender(
        SnapshotStore& store, const SnapshotStore::Capture& captured, SnapshotTimings& timings);
    // source.db_path 为接收节点根目录，身份与容量由本地配置提供。
    explicit SnapshotStream(KVStateMachine::Options source, Index applied);
    ~SnapshotStream();
    SnapshotStream(const SnapshotStream&) = delete;
    SnapshotStream& operator=(const SnapshotStream&) = delete;

    Status read(const nuraft::snapshot& snapshot, Index id,
                nuraft::ptr<nuraft::buffer>& data, bool& last) const;
    // 成功时更新 id 为下一对象号。失败时丢弃本次会话，不可确认或安装。
    Status save(const nuraft::snapshot& snapshot, Index& id, const nuraft::buffer& data,
                bool first, bool last);
    // 消耗已校验的接收目录。只生成候选代，不改变当前 MANIFEST 或运行库。
    StatusOr<v4::SnapshotManifest> stage(NodeId receiver);
    const std::string& generation() const { return manifest_.generation(); }
    std::string verifiedPath() const { return ready_ ? db_ : std::string{}; }

private:
    Status initSender(const SnapshotStore& store);
    Status layout();
    Status receive(const nuraft::snapshot&, Index, const nuraft::buffer&, bool, bool);
    KVStateMachine::Options source_;
    Index applied_;
    v4::SnapshotManifest manifest_;
    std::vector<Index> starts_;
    std::string db_;
    std::string staging_;
    std::string header_;
    std::uint32_t tag_ = 0;
    Index next_ = 0;
    bool sending_ = false;
    bool ready_ = false;
    bool failed_ = false;
};

}  // namespace statekv
