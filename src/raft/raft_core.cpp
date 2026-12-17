/**
 * @file raft_core.cpp
 * @brief 实现选举、日志复制、提交推进与有序应用的 Raft 状态机。
 */

#include "statekv/raft/raft_core.h"

#include <algorithm>
#include <limits>
#include <string>
#include <utility>

#include "statekv/common/crc32.h"

namespace statekv {
namespace {

/// @brief 返回 a + 1，索引上界时保持饱和，避免无符号回绕成 0。
Index nextIndexAfter(Index index) {
    return index == std::numeric_limits<Index>::max() ? index : index + 1;
}

}  // namespace

RaftCore::RaftCore(RaftConfig config, Storage& storage, Transport& transport, const Clock& clock,
                   ApplyFn apply)
    : config_(std::move(config)),
      storage_(storage),
      transport_(transport),
      clock_(clock),
      apply_(std::move(apply)),
      random_(config_.randomSeed) {}

StatusOr<std::unique_ptr<RaftCore>> RaftCore::create(RaftConfig config, Storage& storage,
                                                     Transport& transport, const Clock& clock,
                                                     ApplyFn apply) {
    // step.1 先拒绝会让 quorum 或消息路由失真的配置。
    if (config.nodeId == 0 || config.peers.empty() || config.heartbeatInterval.count() <= 0 ||
        config.electionTimeoutMin.count() <= 0 ||
        config.electionTimeoutMin > config.electionTimeoutMax || config.maxAppendBytes == 0 ||
        config.maxSnapshotBytes == 0) {
        return StatusOr<std::unique_ptr<RaftCore>>(Status::InvalidRequest);
    }
    std::set<NodeId> members{config.nodeId};
    for (const NodeId peer : config.peers) {
        if (peer == 0 || !members.insert(peer).second) {
            return StatusOr<std::unique_ptr<RaftCore>>(Status::InvalidRequest);
        }
    }

    // step.2 恢复失败时拒绝启动，不能带着未知的任期或投票继续服务。
    auto recovery = storage.recover();
    if (recovery.status() != Status::Ok) {
        return StatusOr<std::unique_ptr<RaftCore>>(recovery.status());
    }

    std::unique_ptr<RaftCore> core(new RaftCore(std::move(config), storage, transport, clock,
                                                std::move(apply)));
    RecoveryState state = std::move(recovery).value();
    auto log = RaftLog::recover(state.snapshot.meta, std::move(state.entries));
    if (log.status() != Status::Ok) {
        return StatusOr<std::unique_ptr<RaftCore>>(Status::Corruption);
    }
    if (state.hardState.votedFor != 0 && state.hardState.votedFor != core->config_.nodeId &&
        members.count(state.hardState.votedFor) == 0) {
        return StatusOr<std::unique_ptr<RaftCore>>(Status::Corruption);
    }
    core->hardState_ = state.hardState;
    core->log_ = std::move(log).value();
    core->snapshot_ = state.snapshot;
    // currentTerm 必须覆盖日志中的最高任期，否则重启后的投票/追加会破坏任期单调性。
    const auto lastTerm = core->log_.termAt(core->log_.lastIndex());
    if (!lastTerm || *lastTerm > core->hardState_.currentTerm) {
        return StatusOr<std::unique_ptr<RaftCore>>(Status::Corruption);
    }

    // 快照边界视为已应用；恢复状态机后才能跳过边界之前的日志重放。
    const Index snapshotIndex = core->log_.snapshotMeta().lastIncludedIndex;
    if (snapshotIndex > 0) {
        if (!core->config_.restoreSnapshot) {
            return StatusOr<std::unique_ptr<RaftCore>>(Status::InvalidRequest);
        }
        if (core->config_.restoreSnapshot(core->snapshot_.data) != Status::Ok) {
            return StatusOr<std::unique_ptr<RaftCore>>(Status::Corruption);
        }
    }
    core->commitIndex_ = snapshotIndex;
    core->lastApplied_ = snapshotIndex;
    core->resetElectionTimer(core->now());

    for (std::size_t i = 0; i < core->config_.peers.size(); ++i) {
        Progress progress;
        progress.nextIndex = nextIndexAfter(core->log_.lastIndex());
        core->progress_.push_back(progress);
    }
    return StatusOr<std::unique_ptr<RaftCore>>(std::move(core));
}

void RaftCore::tick() {
    if (failed_) {
        return;
    }
    const auto current = now();
    if (role_ == Role::Leader) {
        if (current >= heartbeatDeadline_) {
            heartbeatDeadline_ = current + config_.heartbeatInterval;
            broadcastAppendEntries();
        }
        return;
    }
    if (current >= electionDeadline_) {
        startElection(current);
    }
}

void RaftCore::onMessage(const proto::Envelope& envelope) {
    if (failed_ || !isPeer(envelope.from())) {
        return;
    }
    switch (envelope.method()) {
        case proto::RPC_METHOD_REQUEST_VOTE: {
            if (envelope.response()) {
                proto::RequestVoteResponse response;
                if (response.ParseFromString(envelope.body())) {
                    handleRequestVoteResponse(envelope, response);
                }
            } else {
                proto::RequestVoteRequest request;
                if (request.ParseFromString(envelope.body())) {
                    handleRequestVote(envelope, request);
                }
            }
            break;
        }
        case proto::RPC_METHOD_APPEND_ENTRIES: {
            if (envelope.response()) {
                proto::AppendEntriesResponse response;
                if (response.ParseFromString(envelope.body())) {
                    handleAppendEntriesResponse(envelope, response);
                }
            } else {
                proto::AppendEntriesRequest request;
                if (request.ParseFromString(envelope.body())) {
                    handleAppendEntries(envelope, request);
                }
            }
            break;
        }
        case proto::RPC_METHOD_INSTALL_SNAPSHOT: {
            if (envelope.response()) {
                proto::InstallSnapshotResponse response;
                if (response.ParseFromString(envelope.body())) {
                    handleInstallSnapshotResponse(envelope, response);
                }
            } else {
                proto::InstallSnapshotRequest request;
                if (request.ParseFromString(envelope.body())) {
                    handleInstallSnapshot(envelope, request);
                }
            }
            break;
        }
        default:
            break;
    }
}

StatusOr<Index> RaftCore::propose(const proto::KvRequest& request) {
    if (failed_) {
        return StatusOr<Index>(Status::Unavailable);
    }
    if (role_ != Role::Leader) {
        return StatusOr<Index>(Status::NotLeader);
    }

    const Index index = nextIndexAfter(log_.lastIndex());
    proto::LogEntry entry;
    entry.set_index(index);
    entry.set_term(hardState_.currentTerm);
    *entry.mutable_command() = request;

    // 先落盘再发布内存日志，保证任何对外可见的追加都可恢复。
    Status status = storage_.appendBatch(index, {entry});
    if (status != Status::Ok) {
        fail(status);
        return StatusOr<Index>(Status::Unavailable);
    }
    status = log_.truncateAndAppend(index, {entry}, commitIndex_);
    if (status != Status::Ok) {
        fail(Status::Corruption);
        return StatusOr<Index>(Status::Unavailable);
    }
    broadcastAppendEntries();
    return StatusOr<Index>(index);
}

Status RaftCore::persistHardState(Term term, NodeId votedFor) {
    Status status = storage_.saveHardState({term, votedFor});
    if (status != Status::Ok) {
        fail(status);
        return status;
    }
    hardState_.currentTerm = term;
    hardState_.votedFor = votedFor;
    return Status::Ok;
}

Status RaftCore::becomeFollower(Term term, NodeId leaderId) {
    Status status = persistHardState(term, 0);
    if (status != Status::Ok) {
        return status;
    }
    role_ = Role::Follower;
    leaderId_ = leaderId;
    votesGranted_.clear();
    // 高任期消息可能来自长期存活的 Leader，重置计时器避免立刻发起新选举。
    resetElectionTimer(now());
    return Status::Ok;
}

void RaftCore::resetElectionTimer(std::chrono::steady_clock::time_point current) {
    electionDeadline_ = current + randomElectionTimeout();
}

std::chrono::milliseconds RaftCore::randomElectionTimeout() {
    std::uniform_int_distribution<std::int64_t> distribution(
        config_.electionTimeoutMin.count(), config_.electionTimeoutMax.count());
    return std::chrono::milliseconds(distribution(random_));
}

void RaftCore::fail(Status status) {
    failed_ = true;
    lastError_ = status;
    role_ = Role::Follower;
    leaderId_ = 0;
    votesGranted_.clear();
}

void RaftCore::startElection(std::chrono::steady_clock::time_point current) {
    const Term term = hardState_.currentTerm + 1;
    // 任期与自投票必须先持久化，成功后才允许投递任何 RequestVote。
    if (persistHardState(term, config_.nodeId) != Status::Ok) {
        return;
    }
    role_ = Role::Candidate;
    leaderId_ = 0;
    votesGranted_.clear();
    votesGranted_.insert(config_.nodeId);
    resetElectionTimer(current);

    for (const NodeId peer : config_.peers) {
        proto::RequestVoteRequest request;
        request.set_term(term);
        request.set_candidate_id(config_.nodeId);
        request.set_last_log_index(log_.lastIndex());
        request.set_last_log_term(log_.termAt(log_.lastIndex()).value_or(0));

        proto::Envelope envelope;
        envelope.set_protocol_version(kRaftProtocolVersion);
        envelope.set_from(config_.nodeId);
        envelope.set_rpc_id(nextRpcId());
        envelope.set_method(proto::RPC_METHOD_REQUEST_VOTE);
        envelope.set_response(false);
        if (!request.SerializeToString(envelope.mutable_body())) {
            fail(Status::Corruption);
            return;
        }
        transport_.send(peer, std::move(envelope));
    }
}

void RaftCore::handleRequestVote(const proto::Envelope& envelope,
                                 const proto::RequestVoteRequest& request) {
    if (request.candidate_id() != envelope.from()) {
        return;
    }
    const Term term = request.term();
    if (term < hardState_.currentTerm) {
        proto::RequestVoteResponse response;
        response.set_term(hardState_.currentTerm);
        response.set_vote_granted(false);
        sendResponse(envelope, std::move(response));
        return;
    }
    if (term > hardState_.currentTerm && becomeFollower(term, 0) != Status::Ok) {
        return;
    }

    const auto localTerm = log_.termAt(log_.lastIndex()).value_or(0);
    const bool upToDate =
        request.last_log_term() > localTerm ||
        (request.last_log_term() == localTerm && request.last_log_index() >= log_.lastIndex());
    const bool canVote =
        hardState_.votedFor == 0 || hardState_.votedFor == request.candidate_id();
    const bool grant = canVote && upToDate;

    if (grant && hardState_.votedFor != request.candidate_id()) {
        // 回包前同步落盘，否则重启后可能在同一任期投出第二票。
        if (persistHardState(term, request.candidate_id()) != Status::Ok) {
            return;
        }
    }
    if (grant) {
        resetElectionTimer(now());
    }

    proto::RequestVoteResponse response;
    response.set_term(hardState_.currentTerm);
    response.set_vote_granted(grant);
    sendResponse(envelope, std::move(response));
}

void RaftCore::handleRequestVoteResponse(const proto::Envelope& envelope,
                                         const proto::RequestVoteResponse& response) {
    if (response.term() > hardState_.currentTerm) {
        becomeFollower(response.term(), 0);
        return;
    }
    if (role_ != Role::Candidate || response.term() != hardState_.currentTerm ||
        !response.vote_granted()) {
        return;
    }
    // 每个节点在同任期只统计一票；过期响应依靠 term 检查自然失效。
    if (votesGranted_.insert(envelope.from()).second &&
        votesGranted_.size() >= quorum()) {
        becomeLeader(now());
    }
}

void RaftCore::becomeLeader(std::chrono::steady_clock::time_point current) {
    role_ = Role::Leader;
    leaderId_ = config_.nodeId;
    votesGranted_.clear();

    for (auto& progress : progress_) {
        progress = Progress{};
        progress.nextIndex = nextIndexAfter(log_.lastIndex());
    }
    heartbeatDeadline_ = current + config_.heartbeatInterval;

    // 新 Leader 的当前任期 Noop 用来建立提交边界，间接提交旧任期日志。
    const Index index = nextIndexAfter(log_.lastIndex());
    proto::LogEntry noop;
    noop.set_index(index);
    noop.set_term(hardState_.currentTerm);
    noop.set_noop(true);
    Status status = storage_.appendBatch(index, {noop});
    if (status != Status::Ok) {
        fail(status);
        return;
    }
    status = log_.truncateAndAppend(index, {noop}, commitIndex_);
    if (status != Status::Ok) {
        fail(Status::Corruption);
        return;
    }
    broadcastAppendEntries();
}

void RaftCore::rejectAppend(const proto::Envelope& request, Index conflictIndex,
                            Term conflictTerm) {
    proto::AppendEntriesResponse response;
    response.set_term(hardState_.currentTerm);
    response.set_success(false);
    response.set_conflict_index(conflictIndex);
    response.set_conflict_term(conflictTerm);
    sendResponse(request, std::move(response));
}

void RaftCore::handleAppendEntries(const proto::Envelope& envelope,
                                   const proto::AppendEntriesRequest& request) {
    if (request.leader_id() != envelope.from()) {
        return;
    }
    const Term term = request.term();
    if (term < hardState_.currentTerm) {
        rejectAppend(envelope, nextIndexAfter(log_.lastIndex()), 0);
        return;
    }
    if (term > hardState_.currentTerm) {
        if (becomeFollower(term, request.leader_id()) != Status::Ok) {
            return;
        }
    }
    // 合法 Leader 的心跳同样重置计时器，即使前置日志暂时不匹配。
    role_ = Role::Follower;
    leaderId_ = request.leader_id();
    votesGranted_.clear();
    resetElectionTimer(now());

    const Index base = log_.snapshotMeta().lastIncludedIndex;
    const Index last = log_.lastIndex();
    const Index prev = request.prev_log_index();

    proto::AppendEntriesResponse response;
    response.set_term(hardState_.currentTerm);

    // step.1 校验前置日志；失败时给出可快速回退的冲突任期/索引。
    if (prev > last || prev < base) {
        rejectAppend(envelope, prev > last ? nextIndexAfter(last) : nextIndexAfter(base), 0);
        return;
    }
    const auto prevTerm = log_.termAt(prev);
    if (!prevTerm || *prevTerm != request.prev_log_term()) {
        rejectAppend(envelope, firstIndexOfTerm(prevTerm.value_or(0), prev),
                     prevTerm.value_or(0));
        return;
    }

    // step.2 跳过已匹配前缀，只把冲突点之后的后缀作为一次持久化批次。
    Index insert = nextIndexAfter(prev);
    int skip = 0;
    for (; skip < request.entries_size(); ++skip) {
        const proto::LogEntry& entry = request.entries(skip);
        if (entry.index() != insert) {
            rejectAppend(envelope, nextIndexAfter(last), 0);
            return;
        }
        const auto existing = log_.termAt(insert);
        if (existing && *existing == entry.term()) {
            insert = nextIndexAfter(insert);
            continue;
        }
        break;
    }

    if (skip < request.entries_size()) {
        if (insert <= commitIndex_) {
            // 正确实现中不会发生：已提交日志不允许被覆盖。拒绝并停止参与。
            fail(Status::Corruption);
            return;
        }
        std::vector<proto::LogEntry> suffix;
        suffix.reserve(static_cast<std::size_t>(request.entries_size() - skip));
        Index expected = insert;
        Term previousTerm = *prevTerm;
        for (int i = skip; i < request.entries_size(); ++i) {
            proto::LogEntry entry = request.entries(i);
            // 索引连续、任期非零且不倒退，才允许进入持久化批次。
            if (entry.index() != expected || entry.term() == 0 ||
                entry.term() < previousTerm) {
                rejectAppend(envelope, nextIndexAfter(last), 0);
                return;
            }
            expected = nextIndexAfter(expected);
            previousTerm = entry.term();
            suffix.push_back(std::move(entry));
        }

        // 先持久化截断+追加，成功后才替换内存日志并确认。
        Status status = storage_.appendBatch(insert, suffix);
        if (status != Status::Ok) {
            fail(status);
            return;
        }
        status = log_.truncateAndAppend(insert, std::move(suffix), commitIndex_);
        if (status != Status::Ok) {
            fail(Status::Corruption);
            return;
        }
    }

    const Index matched = prev + static_cast<Index>(request.entries_size());
    response.set_success(true);
    response.set_match_index(matched);
    response.set_conflict_index(0);
    response.set_conflict_term(0);
    sendResponse(envelope, std::move(response));
    updateFollowerCommit(request.leader_commit(), matched);
}

void RaftCore::handleAppendEntriesResponse(const proto::Envelope& envelope,
                                           const proto::AppendEntriesResponse& response) {
    if (response.term() > hardState_.currentTerm) {
        becomeFollower(response.term(), 0);
        return;
    }
    if (role_ != Role::Leader || response.term() != hardState_.currentTerm) {
        return;
    }
    Progress* found = progressFor(envelope.from());
    if (found == nullptr) {
        return;
    }
    Progress& progress = *found;

    // 每个请求只接受最新一次在途响应，旧响应不得推进 next/match。
    if (progress.inflightRpc == 0 || envelope.rpc_id() != progress.inflightRpc) {
        return;
    }
    if (response.success() && response.match_index() > progress.sentThrough) {
        return;
    }
    progress.inflightRpc = 0;

    if (response.success()) {
        const Index match = response.match_index();
        if (match > progress.matchIndex) {
            progress.matchIndex = match;
            progress.nextIndex = nextIndexAfter(match);
        }
        progress.nextIndex = std::min(nextIndexAfter(log_.lastIndex()), progress.nextIndex);
        advanceCommitIndex();
        // 等待响应期间新增的日志立即合并发送，不必再等一个心跳。
        if (!failed_ && progress.nextIndex <= log_.lastIndex()) {
            sendAppendEntries(envelope.from());
        }
        return;
    }

    // step.1 优先使用冲突任期提示，跳过整个冲突区间。
    Index next = 0;
    if (response.conflict_term() != 0 && response.conflict_index() != 0) {
        const Term conflictTerm = response.conflict_term();
        Index index = std::min(response.conflict_index(), log_.lastIndex());
        const Index base = log_.snapshotMeta().lastIncludedIndex;
        while (index > base + 1) {
            const auto term = log_.termAt(index);
            if (!term || *term != conflictTerm) {
                break;
            }
            --index;
        }
        const auto term = log_.termAt(index);
        next = (term && *term == conflictTerm) ? nextIndexAfter(index)
                                               : response.conflict_index();
    } else if (response.conflict_index() != 0) {
        next = response.conflict_index();
    } else {
        next = progress.nextIndex > 1 ? progress.nextIndex - 1 : 1;
    }

    // step.2 只受已确认前缀和日志末尾约束。不能把 nextIndex 抬到 Leader 的
    // base+1：当 Follower 的 match 落后于 Leader 快照边界时，必须允许
    // nextIndex <= base，让 sendAppendEntries 走 InstallSnapshot。
    const Index lower = std::max<Index>(1, nextIndexAfter(progress.matchIndex));
    const Index upper = nextIndexAfter(log_.lastIndex());
    next = std::max(next, lower);
    next = std::min(next, upper);
    if (next == progress.nextIndex && next > lower) {
        // 同一位置反复失败时逐个回退，避免异常提示造成无效热循环。
        --next;
    }
    progress.nextIndex = next;
    sendAppendEntries(envelope.from());
}

void RaftCore::sendAppendEntries(NodeId peer) {
    Progress* found = progressFor(peer);
    if (found == nullptr) {
        return;
    }
    Progress& progress = *found;
    // 心跳和提案共用每个 Peer 的在途槽。超时才替换 RPC，给丢包重试留出选举余量。
    const auto current = now();
    if ((progress.inflightRpc != 0 || progress.snapshotRpc != 0) && current < progress.retryAt) {
        return;
    }
    const Index base = log_.snapshotMeta().lastIncludedIndex;
    if (progress.nextIndex <= base) {
        sendSnapshot(peer);
        return;
    }

    const Index prev = progress.nextIndex - 1;
    const auto prevTerm = log_.termAt(prev);
    if (!prevTerm) {
        progress.nextIndex = nextIndexAfter(log_.lastIndex());
        return;
    }
    auto slice = log_.slice(progress.nextIndex, config_.maxAppendBytes);
    if (slice.status() != Status::Ok) {
        // 起点越过末尾时纠正进度，下一次心跳按新起点重发，避免带旧 prev 发包。
        progress.nextIndex = nextIndexAfter(log_.lastIndex());
        return;
    }
    std::vector<proto::LogEntry> entries = std::move(slice).value();
    if (entries.empty() && progress.nextIndex <= log_.lastIndex()) {
        // 单条超预算时至少发送一条，避免永久停滞。
        auto single = log_.entryAt(progress.nextIndex);
        if (single.status() == Status::Ok) {
            entries.push_back(std::move(single).value());
        }
    }

    proto::AppendEntriesRequest request;
    request.set_term(hardState_.currentTerm);
    request.set_leader_id(config_.nodeId);
    request.set_prev_log_index(prev);
    request.set_prev_log_term(*prevTerm);
    request.set_leader_commit(commitIndex_);
    for (auto& entry : entries) {
        *request.add_entries() = std::move(entry);
    }

    const std::uint64_t rpcId = nextRpcId();
    progress.inflightRpc = rpcId;
    progress.sentThrough = prev + entries.size();
    progress.retryAt = current + replicationTimeout();

    proto::Envelope envelope;
    envelope.set_protocol_version(kRaftProtocolVersion);
    envelope.set_from(config_.nodeId);
    envelope.set_rpc_id(rpcId);
    envelope.set_method(proto::RPC_METHOD_APPEND_ENTRIES);
    envelope.set_response(false);
    if (!request.SerializeToString(envelope.mutable_body())) {
        fail(Status::Corruption);
        return;
    }
    transport_.send(peer, std::move(envelope));
}

void RaftCore::broadcastAppendEntries() {
    for (const NodeId peer : config_.peers) {
        sendAppendEntries(peer);
    }
}

void RaftCore::advanceCommitIndex() {
    // 只有当前任期日志能凭多数派直接推进提交；旧任期日志随后被间接提交。
    std::vector<Index> matches;
    matches.reserve(config_.peers.size() + 1);
    matches.push_back(log_.lastIndex());
    for (const auto& progress : progress_) {
        matches.push_back(progress.matchIndex);
    }
    std::sort(matches.begin(), matches.end(), std::greater<Index>());
    const Index candidate = matches[quorum() - 1];
    if (candidate <= commitIndex_) {
        return;
    }
    const auto term = log_.termAt(candidate);
    if (!term || *term != hardState_.currentTerm) {
        return;
    }
    commitIndex_ = candidate;
    applyCommitted();
}

void RaftCore::applyCommitted() {
    while (lastApplied_ < commitIndex_) {
        const Index index = lastApplied_ + 1;
        auto entry = log_.entryAt(index);
        if (entry.status() != Status::Ok) {
            fail(Status::Corruption);
            return;
        }
        lastApplied_ = index;
        if (apply_) {
            apply_(entry.value());
        }
    }
    takeSnapshotIfNeeded();
}

void RaftCore::updateFollowerCommit(Index leaderCommit, Index matchedIndex) {
    // 只能提交“本次请求确认匹配”的前缀，本地更长的未校验后缀不得被顺带 apply。
    const Index target = std::min(leaderCommit, std::min(matchedIndex, log_.lastIndex()));
    if (target > commitIndex_) {
        commitIndex_ = target;
        applyCommitted();
    }
}

void RaftCore::takeSnapshotIfNeeded() {
    if (config_.snapshotThreshold == 0 || !config_.snapshotData) {
        return;
    }
    const Index base = log_.snapshotMeta().lastIncludedIndex;
    if (lastApplied_ <= base || lastApplied_ - base < config_.snapshotThreshold) {
        return;
    }
    const auto term = log_.termAt(lastApplied_);
    if (!term) {
        fail(Status::Corruption);
        return;
    }
    auto data = config_.snapshotData();
    if (data.status() != Status::Ok) {
        fail(Status::Corruption);
        return;
    }
    auto retained = log_.slice(nextIndexAfter(lastApplied_),
                               std::numeric_limits<std::size_t>::max());
    if (retained.status() != Status::Ok) {
        fail(Status::Corruption);
        return;
    }

    Snapshot snapshot;
    snapshot.meta = {lastApplied_, *term};
    snapshot.data = std::move(data).value();
    if (snapshot.data.size() > config_.maxSnapshotBytes) {
        // 生成一个对端必然拒收的快照只会制造永久追赶失败，宁可暂时不压缩。
        return;
    }
    // 先原子发布快照与保留后缀，再压缩内存日志。
    Status status = storage_.saveSnapshot(snapshot, retained.value());
    if (status != Status::Ok) {
        fail(status);
        return;
    }
    status = log_.compact(lastApplied_, commitIndex_);
    if (status != Status::Ok) {
        fail(Status::Corruption);
        return;
    }
    snapshot_ = std::move(snapshot);
}

void RaftCore::sendSnapshot(NodeId peer) {
    Progress* found = progressFor(peer);
    if (found == nullptr) {
        return;
    }
    Progress& progress = *found;
    const Index base = log_.snapshotMeta().lastIncludedIndex;
    if (base == 0 || snapshot_.meta.lastIncludedIndex != base || snapshot_.data.empty()) {
        return;
    }
    // 一旦开始补快照，旧的 AppendEntries 响应不再有资格推进复制进度。
    progress.inflightRpc = 0;

    // 新一次传输使用确定性的快照 ID，便于接收端丢弃上一次的残留分块。
    if (progress.snapshotId.empty() || progress.snapshotIndex != base) {
        progress.snapshotId = std::to_string(config_.nodeId) + "-" +
                              std::to_string(hardState_.currentTerm) + "-" +
                              std::to_string(base);
        progress.snapshotData = snapshot_.data;
        progress.snapshotChecksum = crc32(snapshot_.data);
        progress.snapshotOffset = 0;
        progress.snapshotIndex = base;
    }

    constexpr std::size_t kChunkBytes = 16 * 1024;
    const std::size_t remaining = progress.snapshotData.size() - progress.snapshotOffset;
    const std::size_t chunkBytes = std::min(kChunkBytes, remaining);
    proto::InstallSnapshotRequest request;
    request.set_term(hardState_.currentTerm);
    request.set_leader_id(config_.nodeId);
    request.set_snapshot_id(progress.snapshotId);
    request.set_last_included_index(base);
    request.set_last_included_term(snapshot_.meta.lastIncludedTerm);
    request.set_offset(progress.snapshotOffset);
    request.set_data(progress.snapshotData.substr(progress.snapshotOffset, chunkBytes));
    request.set_done(progress.snapshotOffset + chunkBytes == progress.snapshotData.size());
    request.set_total_size(progress.snapshotData.size());
    request.set_checksum(progress.snapshotChecksum);

    proto::Envelope envelope;
    envelope.set_protocol_version(kRaftProtocolVersion);
    envelope.set_from(config_.nodeId);
    envelope.set_rpc_id(nextRpcId());
    envelope.set_method(proto::RPC_METHOD_INSTALL_SNAPSHOT);
    envelope.set_response(false);
    progress.snapshotRpc = envelope.rpc_id();
    progress.retryAt = now() + replicationTimeout();
    if (!request.SerializeToString(envelope.mutable_body())) {
        fail(Status::Corruption);
        return;
    }
    transport_.send(peer, std::move(envelope));
}

void RaftCore::handleInstallSnapshotResponse(const proto::Envelope& envelope,
                                             const proto::InstallSnapshotResponse& response) {
    if (response.term() > hardState_.currentTerm) {
        becomeFollower(response.term(), 0);
        return;
    }
    if (role_ != Role::Leader || response.term() != hardState_.currentTerm) {
        return;
    }
    Progress* found = progressFor(envelope.from());
    if (found == nullptr) {
        return;
    }
    Progress& progress = *found;
    if (progress.snapshotData.empty() || progress.snapshotRpc == 0 ||
        envelope.rpc_id() != progress.snapshotRpc) {
        return;
    }
    progress.snapshotRpc = 0;
    if (!response.accepted()) {
        // 接收端可能因 CRC/偏移要求重传；能用的 next_offset 直接采纳。
        if (response.next_offset() <= progress.snapshotData.size()) {
            progress.snapshotOffset = static_cast<std::size_t>(response.next_offset());
        }
        return;
    }
    const std::size_t nextOffset =
        std::min<std::size_t>(response.next_offset(), progress.snapshotData.size());
    if (nextOffset >= progress.snapshotData.size()) {
        progress.matchIndex = progress.snapshotIndex;
        progress.nextIndex = nextIndexAfter(progress.snapshotIndex);
        progress.snapshotId.clear();
        progress.snapshotData.clear();
        progress.snapshotOffset = 0;
        progress.snapshotIndex = 0;
        sendAppendEntries(envelope.from());
        return;
    }
    progress.snapshotOffset = nextOffset;
    sendSnapshot(envelope.from());
}

void RaftCore::handleInstallSnapshot(const proto::Envelope& envelope,
                                     const proto::InstallSnapshotRequest& request) {
    if (request.leader_id() != envelope.from()) {
        return;
    }
    const Term term = request.term();
    if (term < hardState_.currentTerm) {
        proto::InstallSnapshotResponse response;
        response.set_term(hardState_.currentTerm);
        response.set_accepted(false);
        response.set_next_offset(0);
        sendResponse(envelope, std::move(response));
        return;
    }
    if (term > hardState_.currentTerm && becomeFollower(term, request.leader_id()) != Status::Ok) {
        return;
    }
    role_ = Role::Follower;
    leaderId_ = request.leader_id();
    votesGranted_.clear();
    resetElectionTimer(now());

    proto::InstallSnapshotResponse response;
    response.set_term(hardState_.currentTerm);

    const Index index = request.last_included_index();
    const std::size_t total = static_cast<std::size_t>(request.total_size());
    const std::size_t offset = static_cast<std::size_t>(request.offset());
    const std::size_t dataSize = request.data().size();
    if (index == 0 || term == 0 || request.last_included_term() == 0 ||
        request.last_included_term() > term || request.snapshot_id().empty() || total == 0 ||
        total > config_.maxSnapshotBytes || offset > total || dataSize > total - offset) {
        response.set_accepted(false);
        response.set_next_offset(0);
        sendResponse(envelope, std::move(response));
        return;
    }
    // 已提交状态覆盖了该快照，直接确认，避免回退状态机。
    if (index <= commitIndex_) {
        response.set_accepted(true);
        response.set_next_offset(total);
        sendResponse(envelope, std::move(response));
        return;
    }

    // 真实存储直接分块落受限临时文件；FakeStorage 等仍走内存兜底。
    if (storage_.supportsSnapshotStaging()) {
        SnapshotStageResult staged;
        const Status stageStatus = storage_.stageSnapshotChunk(request, &staged);
        if (stageStatus != Status::Ok) {
            fail(stageStatus);
            return;
        }
        if (!staged.accepted) {
            response.set_accepted(false);
            response.set_next_offset(staged.nextOffset);
            sendResponse(envelope, std::move(response));
            return;
        }
        if (!staged.complete) {
            response.set_accepted(true);
            response.set_next_offset(staged.nextOffset);
            sendResponse(envelope, std::move(response));
            return;
        }
        if (staged.data.size() != total) {
            fail(Status::Corruption);
            return;
        }
        const Status installStatus = installSnapshotData(request, std::move(staged.data));
        if (installStatus != Status::Ok) {
            fail(installStatus);
            return;
        }
    } else {
        // 新快照或断点续传：偏移必须衔接，否则要求对端从缓冲区末尾重发。
        const bool restart = incoming_.id != request.snapshot_id() || incoming_.index != index ||
                             incoming_.term != request.last_included_term() ||
                             incoming_.total != total;
        if (restart) {
            if (offset != 0) {
                response.set_accepted(true);
                response.set_next_offset(0);
                sendResponse(envelope, std::move(response));
                return;
            }
            incoming_.id = request.snapshot_id();
            incoming_.index = index;
            incoming_.term = request.last_included_term();
            incoming_.total = total;
            incoming_.data.clear();
            incoming_.data.reserve(total);
        }
        if (offset != incoming_.data.size()) {
            response.set_accepted(true);
            response.set_next_offset(incoming_.data.size());
            sendResponse(envelope, std::move(response));
            return;
        }
        incoming_.data.append(request.data());
        if (!request.done()) {
            // 只有真正 done 才能确认完整；否则即使凑满 total 也必须重置并要求重发。
            if (incoming_.data.size() == total) {
                incoming_ = IncomingSnapshot{};
                response.set_accepted(false);
                response.set_next_offset(0);
            } else {
                response.set_accepted(true);
                response.set_next_offset(incoming_.data.size());
            }
            sendResponse(envelope, std::move(response));
            return;
        }
        if (incoming_.data.size() != total || crc32(incoming_.data) != request.checksum()) {
            // 校验失败必须整块丢弃，绝不能把可疑字节装入状态机。
            incoming_ = IncomingSnapshot{};
            response.set_accepted(false);
            response.set_next_offset(0);
            sendResponse(envelope, std::move(response));
            return;
        }
        const Status installStatus = installSnapshotData(request, std::move(incoming_.data));
        incoming_ = IncomingSnapshot{};
        if (installStatus != Status::Ok) {
            fail(installStatus);
            return;
        }
    }

    response.set_accepted(true);
    response.set_next_offset(total);
    sendResponse(envelope, std::move(response));
}

Status RaftCore::installSnapshotData(const proto::InstallSnapshotRequest& request,
                                         std::string data) {
    if (!config_.restoreSnapshot) {
        return Status::Unavailable;
    }
    const Index index = request.last_included_index();
    if (data.size() != static_cast<std::size_t>(request.total_size())) {
        return Status::Corruption;
    }

    // 保留本地与快照边界任期一致的未提交后缀，否则全部丢弃。
    std::vector<proto::LogEntry> retained;
    if (log_.termAt(index) && *log_.termAt(index) == request.last_included_term()) {
        auto suffix = log_.slice(nextIndexAfter(index),
                                 std::numeric_limits<std::size_t>::max());
        if (suffix.status() != Status::Ok) {
            return Status::Corruption;
        }
        retained = std::move(suffix).value();
    }

    Snapshot snapshot;
    snapshot.meta = {index, request.last_included_term()};
    snapshot.data = std::move(data);
    Status status = storage_.saveSnapshot(snapshot, retained);
    if (status != Status::Ok) {
        return status;
    }
    auto recovered = RaftLog::recover(snapshot.meta, retained);
    if (recovered.status() != Status::Ok) {
        return Status::Corruption;
    }
    status = config_.restoreSnapshot(snapshot.data);
    if (status != Status::Ok) {
        return Status::Corruption;
    }
    log_ = std::move(recovered).value();
    snapshot_ = std::move(snapshot);
    commitIndex_ = std::max(commitIndex_, index);
    lastApplied_ = index;
    incoming_ = IncomingSnapshot{};
    for (auto& progress : progress_) {
        progress.matchIndex = std::max(progress.matchIndex, index);
        progress.nextIndex = std::max(progress.nextIndex, nextIndexAfter(index));
    }
    return Status::Ok;
}

RaftCore::Progress* RaftCore::progressFor(NodeId peer) {
    const auto found = std::find(config_.peers.begin(), config_.peers.end(), peer);
    if (found == config_.peers.end()) {
        return nullptr;
    }
    return &progress_[static_cast<std::size_t>(std::distance(config_.peers.begin(), found))];
}

bool RaftCore::isPeer(NodeId node) const {
    return std::find(config_.peers.begin(), config_.peers.end(), node) != config_.peers.end();
}

std::size_t RaftCore::quorum() const noexcept { return (config_.peers.size() + 1) / 2 + 1; }

Index RaftCore::firstIndexOfTerm(Term term, Index upTo) const {
    Index index = upTo;
    const Index base = log_.snapshotMeta().lastIncludedIndex;
    while (index > base + 1) {
        const auto previous = log_.termAt(index - 1);
        if (!previous || *previous != term) {
            break;
        }
        --index;
    }
    return index;
}

}  // namespace statekv
