/**
 * @file raft_core.h
 * @brief 定义单线程所有、可注入时钟/网络/存储的 Raft 状态机。
 */

#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <random>
#include <set>
#include <vector>

#include "raft.pb.h"
#include "statekv/common/clock.h"
#include "statekv/common/status.h"
#include "statekv/common/types.h"
#include "statekv/raft/raft_log.h"
#include "statekv/raft/storage.h"
#include "statekv/raft/transport.h"

namespace statekv {

/// Raft 消息信封版本；网络层与模拟层共用，升级协议时集中修改。
constexpr std::uint32_t kRaftProtocolVersion = 1;

/// 固定成员集群的启动参数。超时只影响活性，不改变安全不变量。
struct RaftConfig {
    NodeId nodeId = 0;
    /// 除本节点外的固定成员，至少一个；节点 ID 必须唯一。
    std::vector<NodeId> peers;
    std::chrono::milliseconds heartbeatInterval{50};
    std::chrono::milliseconds electionTimeoutMin{300};
    std::chrono::milliseconds electionTimeoutMax{600};
    /// 单次 AppendEntries 中日志条目的 Protobuf 编码预算。
    std::size_t maxAppendBytes = 256 * 1024;
    /// 仅用于确定性模拟；生产节点由系统熵初始化。
    std::uint64_t randomSeed = 1;
    /// 已应用日志超过该数量后触发本地快照，0 表示关闭。
    std::size_t snapshotThreshold = 0;
    /// 单次快照传输的完整上限，防止对端用超大 total_size 撑爆内存。
    std::size_t maxSnapshotBytes = 64 * 1024 * 1024;
    /// 由状态机提供当前已应用状态的完整字节；为空则无法做快照。
    std::function<StatusOr<std::string>()> snapshotData;
    /// 从快照字节恢复状态机；重启或安装快照后必须能恢复。
    std::function<Status(const std::string&)> restoreSnapshot;
};

/**
 * @brief Raft 核心状态机。
 * @details 所有入口（tick/propose/onMessage）必须由同一个逻辑线程调用。
 * 时钟、网络、存储通过接口注入，因此不依赖真实时间、Socket 或 POSIX 文件。
 * 任何持久化失败都会把节点置为 failed 状态并停止参与共识，避免在未落盘
 * 状态下继续投票或确认日志。
 */
class RaftCore {
public:
    /**
     * @brief 接收一条已提交日志，按索引严格递增、单线程调用。
     * @note 回调不得抛异常、不得重入 RaftCore，也不得访问非确定性外部状态。
     */
    using ApplyFn = std::function<void(const proto::LogEntry&)>;

    /**
     * @brief 从 Storage 恢复 HardState、快照边界与日志后缀后构造核心。
     * @return 配置非法或恢复数据损坏时返回对应错误。
     */
    static StatusOr<std::unique_ptr<RaftCore>> create(RaftConfig config, Storage& storage,
                                                      Transport& transport, const Clock& clock,
                                                      ApplyFn apply);

    RaftCore(const RaftCore&) = delete;
    RaftCore& operator=(const RaftCore&) = delete;

    /// 推进注入时钟驱动的超时检查；必须由所有者周期性调用。
    void tick();

    /// 处理一条已通过传输层校验来源的消息。
    void onMessage(const proto::Envelope& envelope);

    /**
     * @brief 追加一条当前任期的客户端请求并触发复制。
     * @return 新日志索引。非 Leader 返回 NotLeader，持久化失败返回 Unavailable。
     * @note 返回成功只代表已落盘并开始复制，不代表已经提交或应用。
     */
    StatusOr<Index> propose(const proto::KvRequest& request);

    Role role() const noexcept { return role_; }
    Term currentTerm() const noexcept { return hardState_.currentTerm; }
    NodeId leaderId() const noexcept { return leaderId_; }
    Index commitIndex() const noexcept { return commitIndex_; }
    Index lastApplied() const noexcept { return lastApplied_; }
    const RaftLog& log() const noexcept { return log_; }
    /// 持久化失败后节点保持 failed，直到外部重启并重新恢复。
    bool failed() const noexcept { return failed_; }
    Status lastError() const noexcept { return lastError_; }

private:
    struct IncomingSnapshot {
        std::string id;
        std::string data;
        Index index = 0;
        Term term = 0;
        std::size_t total = 0;
    };

    struct Progress {
        Index nextIndex = 1;   ///< 下一条待发送日志，已包含快照偏移。
        Index matchIndex = 0;  ///< 已确认复制到的最高索引。
        std::uint64_t inflightRpc = 0;  ///< 非 0 表示该请求的响应才有效。
        Index sentThrough = 0;  ///< 在途请求最多能确认到此处，不含等待期间的新提案。
        std::chrono::steady_clock::time_point retryAt{};
        // Leader 向该 peer 分块传输快照的临时状态。
        std::string snapshotId;
        std::string snapshotData;
        std::size_t snapshotOffset = 0;
        Index snapshotIndex = 0;
        std::uint32_t snapshotChecksum = 0;
        std::uint64_t snapshotRpc = 0;  ///< 只接受最新分块请求的响应。
    };

    RaftCore(RaftConfig config, Storage& storage, Transport& transport, const Clock& clock,
             ApplyFn apply);

    Status initialize();

    // 角色与持久化。
    Status persistHardState(Term term, NodeId votedFor);
    Status becomeFollower(Term term, NodeId leaderId);
    void resetElectionTimer(std::chrono::steady_clock::time_point now);
    std::chrono::milliseconds randomElectionTimeout();
    void fail(Status status);

    // 选举。
    void startElection(std::chrono::steady_clock::time_point now);
    void handleRequestVote(const proto::Envelope& envelope,
                           const proto::RequestVoteRequest& request);
    void handleRequestVoteResponse(const proto::Envelope& envelope,
                                   const proto::RequestVoteResponse& response);
    void becomeLeader(std::chrono::steady_clock::time_point now);

    // 日志复制与提交。
    void handleAppendEntries(const proto::Envelope& envelope,
                             const proto::AppendEntriesRequest& request);
    void handleAppendEntriesResponse(const proto::Envelope& envelope,
                                     const proto::AppendEntriesResponse& response);
    void sendAppendEntries(NodeId peer);
    void broadcastAppendEntries();
    void rejectAppend(const proto::Envelope& request, Index conflictIndex, Term conflictTerm);
    void advanceCommitIndex();
    void applyCommitted();
    void updateFollowerCommit(Index leaderCommit, Index matchedIndex);

    // 快照生成与安装。
    void takeSnapshotIfNeeded();
    void sendSnapshot(NodeId peer);
    void handleInstallSnapshot(const proto::Envelope& envelope,
                               const proto::InstallSnapshotRequest& request);
    void handleInstallSnapshotResponse(const proto::Envelope& envelope,
                                       const proto::InstallSnapshotResponse& response);
    Status installSnapshotData(const proto::InstallSnapshotRequest& request, std::string data);

    // 消息与查询辅助。
    bool isPeer(NodeId node) const;
    Progress* progressFor(NodeId peer);

    std::chrono::milliseconds replicationTimeout() const {
        // 至少留一个心跳间隔用于重试，紧凑配置下仍给响应半个选举周期。
        return std::max(config_.electionTimeoutMin / 2,
                        config_.electionTimeoutMin - config_.heartbeatInterval);
    }
    std::size_t quorum() const noexcept;
    std::chrono::steady_clock::time_point now() const { return clock_.steadyNow(); }
    /// 将已填充的响应消息编码为 Envelope 并回给请求方。
    template <typename Response>
    void sendResponse(const proto::Envelope& request, Response&& response) {
        proto::Envelope envelope;
        envelope.set_protocol_version(kRaftProtocolVersion);
        envelope.set_from(config_.nodeId);
        envelope.set_rpc_id(request.rpc_id());
        envelope.set_method(request.method());
        envelope.set_response(true);
        if (!response.SerializeToString(envelope.mutable_body())) {
            fail(Status::Corruption);
            return;
        }
        transport_.send(request.from(), std::move(envelope));
    }
    std::uint64_t nextRpcId() noexcept { return nextRpcId_++; }
    Index firstIndexOfTerm(Term term, Index upTo) const;

    RaftConfig config_;
    Storage& storage_;
    Transport& transport_;
    const Clock& clock_;
    ApplyFn apply_;

    std::mt19937_64 random_;
    HardState hardState_;
    RaftLog log_;
    Snapshot snapshot_;  ///< 与 log_ 快照边界一致的状态机字节。
    IncomingSnapshot incoming_;  ///< 落后节点接收分块快照的临时缓冲。
    Role role_ = Role::Follower;
    NodeId leaderId_ = 0;
    Index commitIndex_ = 0;
    Index lastApplied_ = 0;
    std::set<NodeId> votesGranted_;
    std::vector<Progress> progress_;  ///< 与 config_.peers 一一对应。

    std::chrono::steady_clock::time_point electionDeadline_;
    std::chrono::steady_clock::time_point heartbeatDeadline_;
    std::uint64_t nextRpcId_ = 1;

    bool failed_ = false;
    Status lastError_ = Status::Ok;
};

}  // namespace statekv
