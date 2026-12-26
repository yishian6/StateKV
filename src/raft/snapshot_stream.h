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
    static StatusOr<std::unique_ptr<SnapshotStream>> sender(const SnapshotStore& store);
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
