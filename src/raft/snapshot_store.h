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
    std::int64_t sender_us = 0;
};

struct SnapshotBoundary {
    Index index = 0;
    Term term = 0;
    Index config_index = 0;
    std::string config;
    KVStateMachine::Prefix prefix{};

    /// WAL 回收记录和快照清单共享相同的已应用前缀。
    template <typename Record>
    void writeTo(Record& record) const {
        record.set_index(index);
        record.set_term(term);
        record.set_config_index(config_index);
        record.set_config(config);
        record.set_prefix(prefix.data(), prefix.size());
    }
};

// capture 由状态机所有者执行，发布可移交唯一后台任务。发布与安装互斥。
class SnapshotStore {
public:
    SnapshotStore(const std::string& root, const std::string& cluster, std::uint32_t node,
                  KVStateMachine& machine)
        : root_(root), cluster_(cluster), node_(node), machine_(machine) {}

    // 仅由发布者对已经结束所有发送会话的旧代调用。
    // active_work 必须来自完成恢复或持久化切换后的 installed；为空时不删除工作库。
    Status retire(const std::string& generation, const std::string& active_work = {}) const;
    // 仅允许在完成恢复校验且网络尚未启动时调用，此时没有发送会话。
    Status collectOnStartup(const std::string& verified_generation,
                            const std::string& active_work) const;
    class Capture {
        friend class SnapshotStore;
        SnapshotBoundary boundary_;
        KVStateMachine::CheckpointView view_{};
        std::string generation_;
        Capture() = default;
    public:
        const SnapshotBoundary& boundary() const { return boundary_; }
    };

    StatusOr<Capture> capture(const SnapshotBoundary& boundary);
    Status publish(const SnapshotBoundary& boundary);
    // NotFound 仅表示没有正式清单，已发布的文件缺失必须报错。
    StatusOr<SnapshotBoundary> loadLatest() const;

private:
    friend class SnapshotStream;
    Status publishImpl(const Capture& captured, v4::SnapshotManifest& manifest,
                       bool automatic, SnapshotTimings* timings);
    StatusOr<SnapshotBoundary> loadVerified(v4::SnapshotManifest& manifest,
        const KVStateMachine::CheckpointView* view = nullptr) const;
    std::string root_;
    std::string cluster_;
    std::uint32_t node_;
    KVStateMachine& machine_;
};

}  // namespace statekv
