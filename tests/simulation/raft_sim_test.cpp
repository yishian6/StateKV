/**
 * @file raft_sim_test.cpp
 * @brief R01–R10 确定性用例与固定种子混沌测试。
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "fakes.h"
#include "sim_cluster.h"
#include "statekv/raft/raft_core.h"

namespace statekv {
namespace {

using namespace std::chrono_literals;

// ---------------------------------------------------------------- 测试工具

struct SentMessage {
    NodeId peer = 0;
    proto::Envelope envelope;
};

/// 只记录 RaftCore 发出的消息，由用例手动投递，便于构造乱序与崩溃场景。
class CaptureTransport final : public Transport {
public:
    void send(NodeId peer, proto::Envelope message) override {
        sent.push_back(SentMessage{peer, std::move(message)});
    }

    const SentMessage* last(proto::RpcMethod method, bool response = false) const {
        for (auto it = sent.rbegin(); it != sent.rend(); ++it) {
            if (it->envelope.method() == method && it->envelope.response() == response) {
                return &*it;
            }
        }
        return nullptr;
    }

    const SentMessage* lastTo(NodeId peer, proto::RpcMethod method) const {
        for (auto it = sent.rbegin(); it != sent.rend(); ++it) {
            if (it->peer == peer && it->envelope.method() == method &&
                !it->envelope.response()) {
                return &*it;
            }
        }
        return nullptr;
    }

    std::vector<SentMessage> sent;
};

proto::LogEntry noopEntry(Index index, Term term) {
    proto::LogEntry entry;
    entry.set_index(index);
    entry.set_term(term);
    entry.set_noop(true);
    return entry;
}


proto::Envelope requestEnvelope(NodeId from, std::uint64_t rpcId, proto::RpcMethod method,
                               const google::protobuf::Message& body) {
    proto::Envelope envelope;
    envelope.set_protocol_version(1);
    envelope.set_from(from);
    envelope.set_rpc_id(rpcId);
    envelope.set_method(method);
    envelope.set_response(false);
    body.SerializeToString(envelope.mutable_body());
    return envelope;
}

proto::Envelope responseEnvelope(const proto::Envelope& request, NodeId from,
                                 const google::protobuf::Message& body) {
    proto::Envelope envelope;
    envelope.set_protocol_version(1);
    envelope.set_from(from);
    envelope.set_rpc_id(request.rpc_id());
    envelope.set_method(request.method());
    envelope.set_response(true);
    body.SerializeToString(envelope.mutable_body());
    return envelope;
}

std::string describeCluster(const sim::SimCluster& cluster) {
    std::string out;
    for (const NodeId node : {NodeId{1}, NodeId{2}, NodeId{3}}) {
        if (!cluster.alive(node)) {
            out += " n" + std::to_string(node) + "=down";
            continue;
        }
        const auto& core = cluster.core(node);
        out += " n" + std::to_string(node) +
               "(role=" + std::to_string(static_cast<int>(core.role())) +
               ",term=" + std::to_string(core.currentTerm()) +
               ",commit=" + std::to_string(core.commitIndex()) +
               ",applied=" + std::to_string(core.lastApplied()) +
               ",last=" + std::to_string(core.log().lastIndex()) +
               ",base=" + std::to_string(core.log().snapshotMeta().lastIncludedIndex) + ")";
    }
    return out;
}

RaftConfig configFor(NodeId node, std::vector<NodeId> peers, std::uint64_t seed = 7) {
    RaftConfig config;
    config.nodeId = node;
    config.peers = std::move(peers);
    config.heartbeatInterval = 50ms;
    config.electionTimeoutMin = 100ms;
    config.electionTimeoutMax = 100ms;
    config.randomSeed = seed;
    return config;
}

struct CoreFixture {
    sim::FakeClock clock;
    CaptureTransport transport;
    sim::FakeStorage storage;
    std::vector<proto::LogEntry> applied;
    std::unique_ptr<RaftCore> core;

    bool start(RaftConfig config) {
        auto created = RaftCore::create(config, storage, transport, clock,
                                        [this](const proto::LogEntry& entry) {
                                            applied.push_back(entry);
                                        });
        if (created.status() != Status::Ok) {
            return false;
        }
        core = std::move(created).value();
        return true;
    }

    /// 让单节点进入候选并发出 RequestVote。
    SentMessage startElection() {
        clock.advance(150ms);
        core->tick();
        const SentMessage* vote = transport.last(proto::RPC_METHOD_REQUEST_VOTE);
        EXPECT_NE(vote, nullptr);
        return vote == nullptr ? SentMessage{} : *vote;
    }

    void grantVotes(const SentMessage& vote, std::initializer_list<NodeId> voters,
                    Term term) {
        // 复制请求信封：每次回包都可能让 transport.sent 重新分配。
        const proto::Envelope request = vote.envelope;
        for (const NodeId voter : voters) {
            proto::RequestVoteResponse response;
            response.set_term(term);
            response.set_vote_granted(true);
            core->onMessage(responseEnvelope(request, voter, response));
        }
    }
};

proto::RequestVoteRequest voteRequest(Term term, NodeId candidate, Index lastIndex,
                                      Term lastTerm) {
    proto::RequestVoteRequest request;
    request.set_term(term);
    request.set_candidate_id(candidate);
    request.set_last_log_index(lastIndex);
    request.set_last_log_term(lastTerm);
    return request;
}

proto::AppendEntriesRequest appendRequest(Term term, NodeId leader, Index prevIndex,
                                          Term prevTerm,
                                          std::vector<proto::LogEntry> entries = {},
                                          Index leaderCommit = 0) {
    proto::AppendEntriesRequest request;
    request.set_term(term);
    request.set_leader_id(leader);
    request.set_prev_log_index(prevIndex);
    request.set_prev_log_term(prevTerm);
    request.set_leader_commit(leaderCommit);
    for (auto& entry : entries) {
        *request.add_entries() = std::move(entry);
    }
    return request;
}

// ---------------------------------------------------------------- R01–R03

TEST(RaftSim, R01SplitVoteConvergesToOneLeaderPerTerm) {
    sim::SimCluster::Options options;
    options.seed = 42;
    options.electionMin = 100ms;
    options.electionMax = 200ms;
    sim::SimCluster cluster(options);

    ASSERT_TRUE(cluster.runUntil([&cluster] { return cluster.leader() != 0; }, 4000ms))
        << cluster.failure();
    const NodeId first = cluster.leader();
    ASSERT_NE(first, 0U);

    // 继续运行，反复选举也不得出现同任期双主（SimCluster 每步检查）。
    cluster.runFor(2000ms);
    ASSERT_TRUE(cluster.ok()) << cluster.failure();
    EXPECT_NE(cluster.leader(), 0U);
}

TEST(RaftSim, R02HigherTermIsPersistedBeforeBecomingFollower) {
    CoreFixture fixture;
    ASSERT_TRUE(fixture.start(configFor(1, {2, 3})));
    fixture.startElection();
    ASSERT_EQ(fixture.core->role(), Role::Candidate);
    EXPECT_EQ(fixture.core->currentTerm(), 1U);

    proto::RequestVoteRequest request = voteRequest(5, 2, 0, 0);
    fixture.core->onMessage(requestEnvelope(2, 99, proto::RPC_METHOD_REQUEST_VOTE, request));

    EXPECT_EQ(fixture.core->role(), Role::Follower);
    EXPECT_EQ(fixture.core->currentTerm(), 5U);
    EXPECT_EQ(fixture.storage.hardState().currentTerm, 5U);
    EXPECT_EQ(fixture.storage.hardState().votedFor, 2U);

    // 更高 term 的响应同样要先落盘再降级。
    CoreFixture second;
    ASSERT_TRUE(second.start(configFor(1, {2, 3})));
    const SentMessage election = second.startElection();
    proto::RequestVoteResponse response;
    response.set_term(9);
    response.set_vote_granted(false);
    second.core->onMessage(responseEnvelope(election.envelope, 2, response));
    EXPECT_EQ(second.core->role(), Role::Follower);
    EXPECT_EQ(second.core->currentTerm(), 9U);
    EXPECT_EQ(second.storage.hardState().currentTerm, 9U);
}

TEST(RaftSim, R03RejectsCandidatesWithOlderLogs) {
    CoreFixture fixture;
    fixture.storage.seed({2, 0}, {}, {noopEntry(1, 2)});
    ASSERT_TRUE(fixture.start(configFor(1, {2, 3})));

    auto deliver = [&fixture](Term term, NodeId candidate, Index lastIndex, Term lastTerm) {
        fixture.transport.sent.clear();
        fixture.core->onMessage(requestEnvelope(
            candidate, 1, proto::RPC_METHOD_REQUEST_VOTE,
            voteRequest(term, candidate, lastIndex, lastTerm)));
        const SentMessage* reply = fixture.transport.last(proto::RPC_METHOD_REQUEST_VOTE, true);
        EXPECT_NE(reply, nullptr);
        proto::RequestVoteResponse response;
        EXPECT_TRUE(response.ParseFromString(reply->envelope.body()));
        return response;
    };

    EXPECT_FALSE(deliver(3, 2, 1, 1).vote_granted());  // 任期内日志更旧
    EXPECT_FALSE(deliver(3, 3, 0, 2).vote_granted());  // 同任期但索引更短

    const auto granted = deliver(3, 3, 1, 3);
    EXPECT_TRUE(granted.vote_granted());
    EXPECT_EQ(fixture.storage.hardState().votedFor, 3U);
    EXPECT_EQ(fixture.storage.hardState().currentTerm, 3U);
}

// ---------------------------------------------------------------- R04、R09

TEST(RaftSim, R04PrevTermMismatchDoesNotMutateTheLog) {
    CoreFixture fixture;
    fixture.storage.seed({1, 0}, {}, {noopEntry(1, 1), noopEntry(2, 1)});
    ASSERT_TRUE(fixture.start(configFor(1, {2, 3})));

    const auto bad = appendRequest(1, 2, 2, 2, {}, 0);
    fixture.core->onMessage(requestEnvelope(2, 1, proto::RPC_METHOD_APPEND_ENTRIES, bad));

    const SentMessage* reply = fixture.transport.last(proto::RPC_METHOD_APPEND_ENTRIES, true);
    ASSERT_NE(reply, nullptr);
    proto::AppendEntriesResponse response;
    ASSERT_TRUE(response.ParseFromString(reply->envelope.body()));
    EXPECT_FALSE(response.success());
    EXPECT_EQ(response.conflict_term(), 1U);
    EXPECT_EQ(response.conflict_index(), 1U);
    EXPECT_EQ(fixture.core->log().lastIndex(), 2U);
    EXPECT_EQ(fixture.core->log().termAt(2), 1U);

    const auto good = appendRequest(1, 2, 2, 1, {}, 0);
    fixture.core->onMessage(requestEnvelope(2, 2, proto::RPC_METHOD_APPEND_ENTRIES, good));
    reply = fixture.transport.last(proto::RPC_METHOD_APPEND_ENTRIES, true);
    ASSERT_NE(reply, nullptr);
    ASSERT_TRUE(response.ParseFromString(reply->envelope.body()));
    EXPECT_TRUE(response.success());
    EXPECT_EQ(response.match_index(), 2U);
}

TEST(RaftSim, R09DuplicateAppendEntriesIsIdempotent) {
    CoreFixture fixture;
    ASSERT_TRUE(fixture.start(configFor(1, {2, 3})));

    const auto first = appendRequest(1, 2, 0, 0, {noopEntry(1, 1), noopEntry(2, 1)}, 0);
    fixture.core->onMessage(requestEnvelope(2, 1, proto::RPC_METHOD_APPEND_ENTRIES, first));
    const std::size_t writesAfterFirst = fixture.storage.writes();
    EXPECT_EQ(fixture.core->log().lastIndex(), 2U);

    // 完全重复的批次不得再次写入或截断，也不能重复回复失败。
    fixture.core->onMessage(requestEnvelope(2, 2, proto::RPC_METHOD_APPEND_ENTRIES, first));
    EXPECT_EQ(fixture.storage.writes(), writesAfterFirst);
    EXPECT_EQ(fixture.core->log().lastIndex(), 2U);
    EXPECT_EQ(fixture.core->log().termAt(2), 1U);

    // 冲突条目只替换冲突点之后的后缀，已匹配前缀保持不变。
    const auto conflicting =
        appendRequest(1, 2, 0, 0, {noopEntry(1, 1), noopEntry(2, 2)}, 0);
    fixture.core->onMessage(
        requestEnvelope(2, 3, proto::RPC_METHOD_APPEND_ENTRIES, conflicting));
    EXPECT_EQ(fixture.core->log().lastIndex(), 2U);
    EXPECT_EQ(fixture.core->log().termAt(2), 2U);

    fixture.core->onMessage(
        requestEnvelope(2, 4, proto::RPC_METHOD_APPEND_ENTRIES, conflicting));
    EXPECT_EQ(fixture.core->log().termAt(2), 2U);
}

TEST(RaftSim, FollowerCommitStopsAtTheLastEntryMatchedByTheRequest) {
    CoreFixture fixture;
    std::vector<proto::LogEntry> log;
    for (Index index = 1; index <= 10; ++index) {
        log.push_back(noopEntry(index, 2));
    }
    // 本地保留了比本次请求更长、尚未被 Leader 校验的后缀。
    for (Index index = 11; index <= 20; ++index) {
        log.push_back(noopEntry(index, 3));
    }
    fixture.storage.seed({3, 0}, {}, log);
    ASSERT_TRUE(fixture.start(configFor(1, {2, 3})));

    std::vector<proto::LogEntry> batch;
    for (Index index = 6; index <= 10; ++index) {
        batch.push_back(noopEntry(index, 2));
    }
    const auto request = appendRequest(3, 2, 5, 2, batch, 20);
    fixture.core->onMessage(requestEnvelope(2, 1, proto::RPC_METHOD_APPEND_ENTRIES, request));

    // 本次请求只确认到 index=10；11..20 未被 Leader 校验，绝不能提前提交。
    EXPECT_EQ(fixture.core->commitIndex(), 10U);
    EXPECT_EQ(fixture.core->lastApplied(), 10U);
    EXPECT_EQ(fixture.applied.size(), 10U);
    EXPECT_EQ(fixture.core->log().lastIndex(), 20U);
}

// ---------------------------------------------------------------- R05、R06

TEST(RaftSim, R05OldTermEntriesCommitOnlyThroughCurrentTermNoop) {
    CoreFixture fixture;
    fixture.storage.seed({1, 0}, {}, {noopEntry(1, 1)});
    ASSERT_TRUE(fixture.start(configFor(1, {2, 3})));

    const SentMessage vote = fixture.startElection();
    fixture.grantVotes(vote, {2, 3}, 2);
    ASSERT_EQ(fixture.core->role(), Role::Leader);
    ASSERT_EQ(fixture.core->log().lastIndex(), 2U);
    ASSERT_EQ(fixture.core->log().termAt(2), 2U);
    EXPECT_EQ(fixture.core->commitIndex(), 0U);

    // peer2 已复制了旧任期条目 1；仅凭这一点绝不能直接提交。
    const SentMessage* append = fixture.transport.lastTo(2, proto::RPC_METHOD_APPEND_ENTRIES);
    ASSERT_NE(append, nullptr);
    proto::AppendEntriesResponse one;
    one.set_term(2);
    one.set_success(true);
    one.set_match_index(1);
    fixture.core->onMessage(responseEnvelope(append->envelope, 2, one));
    EXPECT_EQ(fixture.core->commitIndex(), 0U);

    fixture.clock.advance(60ms);
    fixture.core->tick();
    append = fixture.transport.lastTo(2, proto::RPC_METHOD_APPEND_ENTRIES);
    ASSERT_NE(append, nullptr);
    proto::AppendEntriesResponse two;
    two.set_term(2);
    two.set_success(true);
    two.set_match_index(2);
    fixture.core->onMessage(responseEnvelope(append->envelope, 2, two));

    // 当前任期 Noop 达到多数派后才把索引 1 一并间接提交。
    EXPECT_EQ(fixture.core->commitIndex(), 2U);
    EXPECT_EQ(fixture.core->lastApplied(), 2U);
    ASSERT_EQ(fixture.applied.size(), 2U);
    EXPECT_EQ(fixture.applied.front().index(), 1U);
}

TEST(RaftSim, R06StaleAppendEntriesResponseCannotAdvanceProgress) {
    CoreFixture fixture;
    ASSERT_TRUE(fixture.start(configFor(1, {2, 3})));
    const SentMessage vote = fixture.startElection();
    fixture.grantVotes(vote, {2}, 1);
    ASSERT_EQ(fixture.core->role(), Role::Leader);

    const SentMessage* firstAppend = fixture.transport.lastTo(2, proto::RPC_METHOD_APPEND_ENTRIES);
    ASSERT_NE(firstAppend, nullptr);
    const std::uint64_t staleRpc = firstAppend->envelope.rpc_id();
    const proto::Envelope staleRequest = firstAppend->envelope;

    fixture.clock.advance(60ms);
    fixture.core->tick();
    const SentMessage* secondAppend = fixture.transport.lastTo(2, proto::RPC_METHOD_APPEND_ENTRIES);
    ASSERT_NE(secondAppend, nullptr);
    ASSERT_NE(secondAppend->envelope.rpc_id(), staleRpc);

    // 旧请求的“成功”响应即使声称复制到很远，也必须被丢弃。
    proto::AppendEntriesResponse stale;
    stale.set_term(1);
    stale.set_success(true);
    stale.set_match_index(99);
    fixture.core->onMessage(responseEnvelope(staleRequest, 2, stale));
    EXPECT_EQ(fixture.core->commitIndex(), 0U);

    proto::AppendEntriesResponse fresh;
    fresh.set_term(1);
    fresh.set_success(true);
    fresh.set_match_index(1);
    fixture.core->onMessage(responseEnvelope(secondAppend->envelope, 2, fresh));
    EXPECT_EQ(fixture.core->commitIndex(), 1U);
}

// ---------------------------------------------------------------- R10

TEST(RaftSim, R10VoteSurvivesRestartWithinTheSameTerm) {
    CoreFixture fixture;
    ASSERT_TRUE(fixture.start(configFor(1, {2, 3})));

    fixture.core->onMessage(requestEnvelope(2, 1, proto::RPC_METHOD_REQUEST_VOTE,
                                             voteRequest(7, 2, 0, 0)));
    ASSERT_EQ(fixture.storage.hardState().currentTerm, 7U);
    ASSERT_EQ(fixture.storage.hardState().votedFor, 2U);

    // 模拟崩溃：丢弃全部易失状态，只从 FakeStorage 恢复。
    fixture.core.reset();
    ASSERT_TRUE(fixture.start(configFor(1, {2, 3})));
    EXPECT_EQ(fixture.core->currentTerm(), 7U);

    fixture.transport.sent.clear();
    fixture.core->onMessage(requestEnvelope(3, 2, proto::RPC_METHOD_REQUEST_VOTE,
                                             voteRequest(7, 3, 0, 0)));
    const SentMessage* reply = fixture.transport.last(proto::RPC_METHOD_REQUEST_VOTE, true);
    ASSERT_NE(reply, nullptr);
    proto::RequestVoteResponse response;
    ASSERT_TRUE(response.ParseFromString(reply->envelope.body()));
    EXPECT_FALSE(response.vote_granted());
    EXPECT_EQ(fixture.storage.hardState().votedFor, 2U);
}

TEST(RaftSim, RejectsPersistedTermBelowLogTerm) {
    CoreFixture fixture;
    fixture.storage.seed({1, 0}, {}, {noopEntry(1, 2)});
    auto created = RaftCore::create(configFor(1, {2, 3}), fixture.storage,
                                    fixture.transport, fixture.clock, {});
    EXPECT_EQ(created.status(), Status::Corruption);
}

// ---------------------------------------------------------------- R07、R08

namespace {

std::uint64_t nextClient = 1;

proto::KvRequest putRequest(const std::string& key, const std::string& value) {
    proto::KvRequest request;
    request.set_client_id("chaos-" + std::to_string(nextClient++));
    request.set_request_id(1);
    request.set_op(proto::KV_OP_PUT);
    request.set_key(key);
    request.set_value(value);
    return request;
}


}  // namespace

TEST(RaftSim, SlowNetworkCommitsDuringBurstAndInstallsSnapshot) {
    sim::SimCluster::Options options;
    options.heartbeat = 30ms;
    options.electionMin = 300ms;
    options.electionMax = 600ms;
    options.network.minLatency = options.network.maxLatency = 40ms;
    options.snapshotThreshold = 5;
    sim::SimCluster cluster(options);
    ASSERT_TRUE(cluster.runUntil([&] { return cluster.leader() != 0; }, 5000ms));
    const NodeId leader = cluster.leader();
    const NodeId lagging = leader == 1 ? 2 : 1;
    cluster.crash(lagging);
    Index last = 0;
    for (int i = 0; i < 40; ++i) {
        auto result = cluster.propose(leader, putRequest(std::to_string(i), std::string(1024, 'x')));
        ASSERT_EQ(result.status(), Status::Ok);
        last = result.value();
        cluster.step();
    }
    ASSERT_GT(cluster.core(leader).commitIndex(), 1U) << cluster.failure();
    ASSERT_TRUE(cluster.runUntil([&] { return cluster.core(leader).commitIndex() >= last; }, 2s));
    ASSERT_GT(cluster.core(leader).log().snapshotMeta().lastIncludedIndex, 0U);
    cluster.restart(lagging);
    ASSERT_TRUE(cluster.runUntil([&] { return cluster.core(lagging).lastApplied() >= last; }, 5s))
        << cluster.failure();
    EXPECT_TRUE(cluster.ok()) << cluster.failure();
}

TEST(RaftSim, R07IsolatedLeaderCannotCommitAndMajorityElectsNewLeader) {
    sim::SimCluster::Options options;
    options.seed = 7;
    options.network.minLatency = 2ms;
    options.network.maxLatency = 8ms;
    sim::SimCluster cluster(options);

    ASSERT_TRUE(cluster.runUntil([&cluster] { return cluster.leader() != 0; }, 3000ms))
        << cluster.failure();
    const NodeId oldLeader = cluster.leader();
    const Term oldTerm = cluster.core(oldLeader).currentTerm();
    const Index oldCommit = cluster.core(oldLeader).commitIndex();

    cluster.isolate(oldLeader);
    const auto proposed = cluster.propose(oldLeader, putRequest("isolated", "value"));
    ASSERT_EQ(proposed.status(), Status::Ok);
    cluster.runFor(1500ms);

    const NodeId newLeader = cluster.leader();
    ASSERT_NE(newLeader, 0U);
    EXPECT_NE(newLeader, oldLeader);
    EXPECT_GT(cluster.core(newLeader).currentTerm(), oldTerm);
    // 少数派旧 Leader 的提交索引不得前进，也不能确认这次写入。
    EXPECT_EQ(cluster.core(oldLeader).commitIndex(), oldCommit);

    // 多数派仍可提交新的写入并对外服务。
    auto served = cluster.propose(newLeader, putRequest("after-failover", "ok"));
    ASSERT_EQ(served.status(), Status::Ok);
    ASSERT_TRUE(cluster.runUntil(
        [&cluster, newLeader, index = served.value()] {
            return cluster.core(newLeader).commitIndex() >= index;
        },
        2000ms))
        << cluster.failure();
    EXPECT_TRUE(cluster.ok()) << cluster.failure();
}

TEST(RaftSim, R08HealingPartitionRepairsConflictingSuffix) {
    sim::SimCluster::Options options;
    options.seed = 11;
    options.network.minLatency = 2ms;
    options.network.maxLatency = 8ms;
    sim::SimCluster cluster(options);

    ASSERT_TRUE(cluster.runUntil([&cluster] { return cluster.leader() != 0; }, 3000ms))
        << cluster.failure();
    const NodeId oldLeader = cluster.leader();
    cluster.isolate(oldLeader);

    auto orphan = cluster.propose(oldLeader, putRequest("orphan", "lost"));
    ASSERT_EQ(orphan.status(), Status::Ok);

    ASSERT_TRUE(cluster.runUntil(
        [&cluster, oldLeader] {
            const NodeId leader = cluster.leader();
            return leader != 0 && leader != oldLeader;
        },
        3000ms))
        << cluster.failure();
    const NodeId newLeader = cluster.leader();

    auto committed = cluster.propose(newLeader, putRequest("survivor", "kept"));
    ASSERT_EQ(committed.status(), Status::Ok);
    ASSERT_TRUE(cluster.runUntil(
        [&cluster, newLeader, index = committed.value()] {
            return cluster.core(newLeader).commitIndex() >= index;
        },
        2000ms))
        << cluster.failure();

    cluster.heal();
    cluster.runFor(2000ms);
    ASSERT_TRUE(cluster.ok()) << cluster.failure();
    ASSERT_EQ(cluster.leaders().size(), 1U);
    EXPECT_EQ(cluster.leader(), newLeader);
    EXPECT_EQ(cluster.core(oldLeader).role(), Role::Follower);
    EXPECT_GE(cluster.core(oldLeader).commitIndex(), committed.value());

    // 冲突后缀被替换：孤立 Leader 上未提交的 orphan 不得出现在已提交历史。
    for (const NodeId node : {NodeId{1}, NodeId{2}, NodeId{3}}) {
        if (!cluster.alive(node)) {
            continue;
        }
        const auto entry = cluster.core(node).log().entryAt(orphan.value());
        if (entry.status() == Status::Ok && entry.value().has_command()) {
            EXPECT_NE(entry.value().command().key(), "orphan");
        }
    }
}

TEST(RaftSim, PersistenceFailureStopsParticipationBeforeAnyRpc) {
    CoreFixture fixture;
    ASSERT_TRUE(fixture.start(configFor(1, {2, 3})));
    fixture.storage.setFailWrites(true);

    fixture.clock.advance(150ms);
    fixture.core->tick();
    EXPECT_TRUE(fixture.core->failed());
    EXPECT_EQ(fixture.core->lastError(), Status::Unavailable);
    EXPECT_EQ(fixture.core->role(), Role::Follower);
    // 任期/投票没有落盘，绝不能对外发出 RequestVote。
    EXPECT_EQ(fixture.transport.last(proto::RPC_METHOD_REQUEST_VOTE), nullptr);
    EXPECT_EQ(fixture.storage.hardState().currentTerm, 0U);
}

// ---------------------------------------------------------------- 快照

TEST(RaftSim, SnapshotInstallAndRestartRecoverStateMachine) {
    sim::SimCluster::Options options;
    options.seed = 21;
    options.heartbeat = 30ms;
    options.electionMin = 120ms;
    options.electionMax = 300ms;
    options.snapshotThreshold = 5;
    options.network.minLatency = 2ms;
    options.network.maxLatency = 8ms;
    options.network.dropPercent = 15;
    sim::SimCluster cluster(options);

    ASSERT_TRUE(cluster.runUntil([&cluster] { return cluster.leader() != 0; }, 5000ms))
        << cluster.failure();
    const NodeId leader = cluster.leader();
    NodeId follower = leader == 1 ? 2 : 1;
    cluster.crash(follower);

    // 只有多数派存活时仍可提交；Leader 会在应用阈值后压缩日志。
    Index last = 0;
    for (int i = 0; i < 14; ++i) {
        const auto proposed = cluster.propose(
            leader,
            putRequest("snap" + std::to_string(i),
                       std::string(8000, static_cast<char>('a' + i % 26))));
        ASSERT_EQ(proposed.status(), Status::Ok);
        last = proposed.value();
        ASSERT_TRUE(cluster.runUntil(
            [&cluster, leader, last] { return cluster.core(leader).commitIndex() >= last; },
            1500ms))
            << cluster.failure();
    }
    cluster.runFor(300ms);
    ASSERT_TRUE(cluster.ok()) << cluster.failure();
    const Index leaderSnapshot = cluster.core(leader).log().snapshotMeta().lastIncludedIndex;
    ASSERT_GT(leaderSnapshot, 0U);

    // 落后节点重启后只能靠 InstallSnapshot 补齐，不能要求 Leader 保留全部旧日志。
    cluster.restart(follower);
    ASSERT_TRUE(cluster.runUntil(
        [&cluster, follower, last] { return cluster.core(follower).commitIndex() >= last; },
        4000ms))
        << cluster.failure();
    ASSERT_TRUE(cluster.ok()) << cluster.failure();
    EXPECT_GT(cluster.core(follower).log().snapshotMeta().lastIncludedIndex, 0U);
    // 快照大于单个分块（16 KiB），确认分块传输而非偶然一包传完。
    EXPECT_GT(cluster.fakeStorage(follower).snapshot().data.size(), 16U * 1024U);
    EXPECT_EQ(cluster.stateMachine(follower).lastApplied(),
              cluster.core(follower).lastApplied());

    // 从快照恢复后再次崩溃重启，状态机必须直接恢复到快照边界。
    const Index installed = cluster.core(follower).log().snapshotMeta().lastIncludedIndex;
    const Index appliedBefore = cluster.core(follower).lastApplied();
    cluster.crash(follower);
    cluster.restart(follower);
    EXPECT_EQ(cluster.core(follower).lastApplied(), installed);
    EXPECT_EQ(cluster.stateMachine(follower).lastApplied(), installed);
    EXPECT_EQ(cluster.core(follower).currentTerm(),
              cluster.fakeStorage(follower).hardState().currentTerm);
    cluster.runFor(500ms);
    ASSERT_TRUE(cluster.ok()) << cluster.failure();
    EXPECT_GE(cluster.core(follower).lastApplied(), appliedBefore);
}

TEST(RaftSim, InstalledSnapshotRestoresDeduplicationTable) {
    sim::SimCluster::Options options;
    options.seed = 33;
    options.heartbeat = 30ms;
    options.electionMin = 120ms;
    options.electionMax = 300ms;
    options.snapshotThreshold = 5;
    options.network.minLatency = 2ms;
    options.network.maxLatency = 8ms;
    sim::SimCluster cluster(options);

    ASSERT_TRUE(cluster.runUntil([&cluster] { return cluster.leader() != 0; }, 3000ms))
        << cluster.failure();
    const NodeId leader = cluster.leader();
    const NodeId follower = leader == 1 ? 2 : 1;
    cluster.crash(follower);

    proto::KvRequest pinned;
    pinned.set_client_id("dedup-client");
    pinned.set_request_id(1);
    pinned.set_op(proto::KV_OP_PUT);
    pinned.set_key("dedup-key");
    pinned.set_value("original");
    const auto first = cluster.propose(leader, pinned);
    ASSERT_EQ(first.status(), Status::Ok);
    const Index firstIndex = first.value();
    ASSERT_TRUE(cluster.runUntil(
        [&cluster, leader, firstIndex] {
            return cluster.core(leader).commitIndex() >= firstIndex;
        },
        1500ms))
        << cluster.failure();

    // 继续提交，推动快照边界越过这条已执行请求，确保其去重记录进入快照。
    Index last = firstIndex;
    for (int i = 0; i < 12; ++i) {
        const auto proposed = cluster.propose(
            leader, putRequest("pad" + std::to_string(i), "value"));
        ASSERT_EQ(proposed.status(), Status::Ok);
        last = proposed.value();
        ASSERT_TRUE(cluster.runUntil(
            [&cluster, leader, last] { return cluster.core(leader).commitIndex() >= last; },
            1500ms))
            << cluster.failure();
    }
    ASSERT_TRUE(cluster.runUntil(
        [&cluster, leader, firstIndex] {
            return cluster.core(leader).log().snapshotMeta().lastIncludedIndex > firstIndex;
        },
        2000ms))
        << cluster.failure();

    cluster.restart(follower);
    ASSERT_TRUE(cluster.runUntil(
        [&cluster, follower, last] { return cluster.core(follower).commitIndex() >= last; },
        4000ms))
        << cluster.failure();
    ASSERT_TRUE(cluster.ok()) << cluster.failure();

    const Snapshot& installed = cluster.fakeStorage(follower).snapshot();
    ASSERT_GT(installed.meta.lastIncludedIndex, firstIndex);
    KVStateMachine restored;
    ASSERT_EQ(restored.restoreSnapshot(installed.data), Status::Ok);
    // 同一 client_id/request_id 的重试必须命中快照里的去重表，返回首次执行的 revision。
    const auto replay = restored.apply(restored.lastApplied() + 1, pinned);
    EXPECT_EQ(replay.status(), proto::KV_STATUS_OK);
    EXPECT_EQ(replay.revision(), firstIndex);
}

// ---------------------------------------------------------------- 混沌

TEST(RaftSim, ChaosHundredSeedsPreserveSafetyInvariants) {
    for (std::uint64_t seed = 1; seed <= 100; ++seed) {
        sim::SimCluster::Options options;
        options.seed = seed;
        options.heartbeat = 30ms;
        options.electionMin = 120ms;
        options.electionMax = 320ms;
        options.network.minLatency = 2ms;
        options.network.maxLatency = 25ms;
        options.network.dropPercent = 10;
        options.network.duplicatePercent = 5;
        options.snapshotThreshold = 17;
        sim::SimCluster cluster(options);

        sim::Rng chaos(seed * 977 + 13);
        std::map<NodeId, std::int64_t> downUntil;
        std::uint64_t proposals = 0;

        for (int step = 0; step < 260; ++step) {
            const std::int64_t tick = step * options.step.count();
            for (const NodeId node : {NodeId{1}, NodeId{2}, NodeId{3}}) {
                auto down = downUntil.find(node);
                if (down != downUntil.end() && tick >= down->second) {
                    cluster.restart(node);
                    downUntil.erase(down);
                }
            }

            if (chaos.chance(3)) {
                cluster.isolate(static_cast<NodeId>(chaos.between(1, 3)));
            }
            if (chaos.chance(8)) {
                cluster.heal();
            }
            if (chaos.chance(2)) {
                const NodeId victim = static_cast<NodeId>(chaos.between(1, 3));
                const NodeId leader = cluster.leader();
                if (victim != leader && cluster.alive(victim)) {
                    cluster.crash(victim);
                    downUntil[victim] = tick + options.step.count() * 8;
                }
            }

            const NodeId leader = cluster.leader();
            if (leader != 0 && chaos.chance(35)) {
                const auto result = cluster.propose(
                    leader, putRequest("k" + std::to_string(proposals),
                                       "v" + std::to_string(seed)));
                if (result.status() == Status::Ok) {
                    ++proposals;
                }
            }

            cluster.step();
            ASSERT_TRUE(cluster.ok()) << "seed=" << seed << " step=" << step << ": "
                                      << cluster.failure();
        }

        cluster.heal();
        for (const NodeId node : {NodeId{1}, NodeId{2}, NodeId{3}}) {
            if (!cluster.alive(node)) {
                cluster.restart(node);
            }
        }
        cluster.runFor(3000ms);
        ASSERT_TRUE(cluster.ok()) << "seed=" << seed << " final: " << cluster.failure();
        ASSERT_NE(cluster.leader(), 0U) << "seed=" << seed << " failed to elect";
        ASSERT_EQ(cluster.leaders().size(), 1U) << "seed=" << seed;

        // 收敛后三副本最终提交索引应可继续推进。
        const NodeId leader = cluster.leader();
        const auto finalWrite = cluster.propose(leader, putRequest("final", "value"));
        ASSERT_EQ(finalWrite.status(), Status::Ok);
        const Index finalIndex = finalWrite.value();
        const bool converged = cluster.runUntil(
            [&cluster, finalIndex] {
                for (const NodeId node : {NodeId{1}, NodeId{2}, NodeId{3}}) {
                    if (cluster.alive(node) &&
                        cluster.core(node).lastApplied() < finalIndex) {
                        return false;
                    }
                }
                return true;
            },
            3000ms);
        ASSERT_TRUE(converged) << "seed=" << seed << " failure=" << cluster.failure()
                               << describeCluster(cluster);
        ASSERT_TRUE(cluster.ok()) << "seed=" << seed << " tail: " << cluster.failure();

        // 收敛后每个存活副本应用同一前缀，序列化状态必须逐字节一致。
        std::string reference;
        for (const NodeId node : {NodeId{1}, NodeId{2}, NodeId{3}}) {
            if (!cluster.alive(node)) {
                continue;
            }
            const auto snapshot = cluster.stateMachine(node).serializeSnapshot();
            ASSERT_EQ(snapshot.status(), Status::Ok) << "seed=" << seed;
            if (reference.empty()) {
                reference = snapshot.value();
            } else {
                EXPECT_EQ(reference, snapshot.value()) << "seed=" << seed << " node=" << node;
            }
        }
    }
}

}  // namespace
}  // namespace statekv
