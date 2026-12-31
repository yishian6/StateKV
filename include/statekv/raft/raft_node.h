/**
 * @file raft_node.h
 * @brief 定义 M3 三节点用的 NuRaft 适配节点。
 */

#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "statekv/common/status.h"
#include "statekv/service/command_service.h"

namespace statekv {

class KVStateMachine;

struct RaftMember {
    std::uint32_t id = 0;
    std::string host;
    std::uint32_t raft_port = 0;
};

struct RaftNodeOptions {
    /// 默认启用扩展构建已验证的组合。Baseline 保留逐条写、日志读和同步快照。
    enum class Profile { Default, Baseline };
    RaftNodeOptions() : RaftNodeOptions(Profile::Default) {}
    explicit RaftNodeOptions(Profile profile);

    std::string data_dir;
    std::string cluster_id;
    bool fresh = false;
    std::uint32_t node_id = 0;
    std::uint32_t bootstrap_node_id = 0;
    std::vector<RaftMember> members;
    ServiceOptions service_options;
    std::chrono::milliseconds request_timeout{1500};
    // 主节点合并当前排队命令，启用 NuRaft 单锁模式。
    bool group_commit = false;
    /// 后台校验和发布自动快照。创建检查点仍由应用线程完成。
    bool async_snapshot = false;
    /// 快照覆盖的日志中保留最后一段，落后较少的副本仍可直接追赶。
    static constexpr std::int32_t kReservedLogItems = 5000;
    /// 触发间隔必须大于保留窗口，使首次快照就能推进回收边界。
    std::int32_t snapshot_distance = 10000;
    /// 允许跟随者合并纯新增业务日志的同步。
    bool follower_batch = false;
    /// 通过本任期多数派确认与本地应用进度提供无日志 Get。
    bool read_index = false;
    /// 压测对照用，逐条追加也使用 NuRaft 单锁。
    bool single_mutex = false;
    /// 仅合并已提交的连续业务日志，1 保持逐条应用。
    std::size_t apply_batch = 1;

    /// 检查当前构建支持的应用上限，未启用 NuRaft 扩展时仅接受 1。
    static bool supportsApplyBatch(std::size_t limit) noexcept;
};

/**
 * @brief 把业务命令提交给 NuRaft，并在提交回调中应用状态机。
 *
 * 重启时从分段 WAL 和 raft_meta 加载日志、配置与任期投票。
 * bootstrap 节点负责选举后逐个加入其余成员；所有节点在配置包含全部正常成员后才对外开放业务。
 * 提交队列有界；worker 线程负责 append_entries，NuRaft 提交线程独占访问 KVStateMachine。
 */
class RaftNode final : public CommandService {
    struct Impl;
    struct FactoryKey {
        explicit FactoryKey() {}
    };

public:
    // 仅 start 可创建 FactoryKey，同时允许 make_unique 调用构造函数。
    RaftNode(FactoryKey, std::unique_ptr<Impl> impl);
    /// 持有节点目录锁、打开业务库之前完成未决安装并选择业务库路径。
    static StatusOr<std::string> recoverStatePath(const RaftNodeOptions& options);
    static StatusOr<std::unique_ptr<RaftNode>> start(RaftNodeOptions options,
                                                     KVStateMachine& machine);
    /// 持有节点目录锁且尚未启动网络时，验证完整历史并发布本地副本。
    static Status checkpointOffline(RaftNodeOptions options, KVStateMachine& machine);
    ~RaftNode() override;
    RaftNode(const RaftNode&) = delete;
    RaftNode& operator=(const RaftNode&) = delete;

    [[nodiscard]] SubmitOutcome trySubmit(std::string command,
                                          Completion completion) override;
    bool hasFatalError() const noexcept override;

    /**
     * @brief 等待集群具备全部配置成员；bootstrap 节点在此逐个加入其他节点。
     * @return 成功返回 Ok；超时返回 Timeout；内部故障返回 Unavailable。
     */
    Status establish(std::chrono::milliseconds timeout);

    /// 停止提交、完成等待请求、停止 NuRaft 并释放其线程。幂等。
    void stop();

private:
    std::unique_ptr<Impl> impl_;
};

}  // namespace statekv
