#pragma once

#include "statekv/kv/state_machine.h"

namespace statekv {

namespace v4 { class SnapshotManifest; }

struct SnapshotTimings {
    std::int64_t previous_us = 0;
    std::int64_t checkpoint_us = 0;
    std::int64_t verify_us = 0;
    std::int64_t inventory_us = 0;
    std::int64_t manifest_us = 0;
};

struct SnapshotBoundary {
    Index index = 0;
    Term term = 0;
    Index config_index = 0;
    std::string config;
    KVStateMachine::Prefix prefix{};
};

// 持节点目录独占锁的状态机所有者串行使用。只有 MANIFEST 指向的代可读。
class SnapshotStore {
public:
    SnapshotStore(const std::string& root, const std::string& cluster, std::uint32_t node,
                  KVStateMachine& machine)
        : root_(root), cluster_(cluster), node_(node), machine_(machine) {}

    // 仅由发布者对已经结束所有发送会话的旧代调用。
    Status retire(const std::string& generation) const;
    // 仅允许在完成恢复校验且网络尚未启动时调用，此时没有发送会话。
    Status collectOnStartup() const;
    Status publish(const SnapshotBoundary& boundary, bool automatic = false,
                   SnapshotTimings* timings = nullptr);
    // NotFound 仅表示没有正式清单，已发布的文件缺失必须报错。
    StatusOr<SnapshotBoundary> loadLatest() const;

private:
    friend class SnapshotStream;
    StatusOr<SnapshotBoundary> loadVerified(v4::SnapshotManifest& manifest) const;
    std::string root_;
    std::string cluster_;
    std::uint32_t node_;
    KVStateMachine& machine_;
};

}  // namespace statekv
