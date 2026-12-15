/**
 * @file sim_cluster.h
 * @brief 同进程三节点 Raft 模拟器与安全不变量检查器。
 */

#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "fakes.h"
#include "kv.pb.h"
#include "statekv/kv/kv_state_machine.h"
#include "statekv/raft/raft_core.h"

namespace statekv {
namespace sim {

/**
 * @brief 由单一事件循环驱动的固定成员集群。
 * @details 每个节点默认拥有独立 FakeStorage 与 KVStateMachine，也可通过
 * Options::storageFactory 注入真实 Storage；消息只经 FakeTransport 传递。
 * 所有随机性来自 Options::seed，因此相同种子必然复现同一执行序列。
 */
class SimCluster {
public:
    struct Options {
        int nodes = 3;
        std::uint64_t seed = 1;
        std::chrono::milliseconds step{10};
        std::chrono::milliseconds heartbeat{40};
        std::chrono::milliseconds electionMin{150};
        std::chrono::milliseconds electionMax{300};
        /// 大于 0 时每个节点在应用该数量日志后生成快照。
        std::size_t snapshotThreshold = 0;
        /// 为空时使用 FakeStorage；测试可注入真实 WalStorage。
        std::function<std::unique_ptr<Storage>(NodeId)> storageFactory;
        FakeTransport::Settings network;
    };

    explicit SimCluster(Options options) : options_(std::move(options)), clock_(), net_(clock_, seedFor(options_.seed, 0x51)) {
        if (options_.nodes < 3) {
            throw std::invalid_argument("Raft simulation needs at least three nodes");
        }
        if (options_.step.count() <= 0) {
            throw std::invalid_argument("simulation step must be positive");
        }
        std::vector<NodeId> ids;
        for (int i = 1; i <= options_.nodes; ++i) {
            ids.push_back(static_cast<NodeId>(i));
        }
        for (const NodeId id : ids) {
            Node node;
            node.id = id;
            if (options_.storageFactory) {
                node.storage = options_.storageFactory(id);
                if (!node.storage) {
                    throw std::runtime_error("storage factory returned null");
                }
            } else {
                node.storage = std::make_unique<FakeStorage>();
            }
            node.stateMachine = std::make_unique<KVStateMachine>();
            nodes_.emplace(id, std::move(node));
        }
        for (const NodeId id : ids) {
            createCore(id);
        }
    }

    SimCluster(const SimCluster&) = delete;
    SimCluster& operator=(const SimCluster&) = delete;

    /// 推进一个固定步长：先到期投递，再让各节点检查超时。
    void step() {
        clock_.advance(options_.step);
        net_.deliverDue(clock_.steadyNow(), [this](NodeId to, const proto::Envelope& message) {
            auto found = nodes_.find(to);
            if (found == nodes_.end() || !found->second.alive || !found->second.core) {
                return;
            }
            found->second.core->onMessage(message);
        });
        for (auto& pair : nodes_) {
            if (pair.second.alive && pair.second.core) {
                pair.second.core->tick();
            }
        }
        checkAll();
    }

    void runFor(std::chrono::milliseconds duration) {
        const auto steps = duration.count() / options_.step.count();
        for (std::int64_t i = 0; i < steps; ++i) {
            step();
        }
    }

    /// @return 在预算内满足条件返回 true；期间发生不变量违背会立即返回 false。
    bool runUntil(const std::function<bool()>& predicate, std::chrono::milliseconds budget) {
        const auto steps = budget.count() / options_.step.count();
        for (std::int64_t i = 0; i < steps; ++i) {
            if (predicate()) {
                return true;
            }
            step();
            if (!failure_.empty()) {
                return false;
            }
        }
        return predicate();
    }

    /// 返回当前任期最高的活跃 Leader；没有或出现同任期双主时返回 0。
    NodeId leader() const {
        NodeId best = 0;
        Term bestTerm = 0;
        for (const auto& pair : nodes_) {
            const Node& node = pair.second;
            if (!node.alive || !node.core || node.core->role() != Role::Leader) {
                continue;
            }
            if (node.core->currentTerm() > bestTerm) {
                bestTerm = node.core->currentTerm();
                best = node.id;
            } else if (node.core->currentTerm() == bestTerm) {
                return 0;
            }
        }
        return best;
    }

    std::vector<NodeId> leaders() const {
        std::vector<NodeId> result;
        for (const auto& pair : nodes_) {
            if (pair.second.alive && pair.second.core &&
                pair.second.core->role() == Role::Leader) {
                result.push_back(pair.second.id);
            }
        }
        return result;
    }

    StatusOr<Index> propose(NodeId node, const proto::KvRequest& request) {
        auto found = nodes_.find(node);
        if (found == nodes_.end() || !found->second.alive || !found->second.core) {
            return StatusOr<Index>(Status::Unavailable);
        }
        return found->second.core->propose(request);
    }


    // 故障注入。
    void isolate(NodeId node) {
        for (const auto& pair : nodes_) {
            if (pair.first != node) {
                net_.block(node, pair.first);
            }
        }
    }

    void partition(const std::vector<NodeId>& a, const std::vector<NodeId>& b) {
        for (const NodeId left : a) {
            for (const NodeId right : b) {
                if (left != right) {
                    net_.block(left, right);
                }
            }
        }
    }

    void heal() { net_.clearPartitions(); }

    void crash(NodeId node) {
        auto found = nodes_.find(node);
        if (found == nodes_.end()) {
            return;
        }
        found->second.core.reset();
        if (options_.storageFactory) {
            found->second.storage.reset();
        }
        found->second.stateMachine = std::make_unique<KVStateMachine>();
        found->second.alive = false;
        found->second.lastCommit = 0;
    }

    void restart(NodeId node) {
        auto found = nodes_.find(node);
        if (found == nodes_.end() || found->second.alive) {
            return;
        }
        found->second.stateMachine = std::make_unique<KVStateMachine>();
        found->second.lastCommit = 0;
        if (options_.storageFactory) {
            found->second.storage = options_.storageFactory(node);
            if (!found->second.storage) {
                throw std::runtime_error("failed to reopen storage on restart");
            }
        }
        found->second.alive = true;
        createCore(node);
    }

    // 观察接口。
    RaftCore& core(NodeId node) { return *nodes_.at(node).core; }
    const RaftCore& core(NodeId node) const { return *nodes_.at(node).core; }
    Storage& storage(NodeId node) { return *nodes_.at(node).storage; }
    const Storage& storage(NodeId node) const { return *nodes_.at(node).storage; }
    /// @brief 仅在默认 FakeStorage 集群中可用；真实存储请用 storage()。
    FakeStorage& fakeStorage(NodeId node) {
        auto* fake = dynamic_cast<FakeStorage*>(nodes_.at(node).storage.get());
        if (fake == nullptr) {
            throw std::logic_error("cluster is not backed by FakeStorage");
        }
        return *fake;
    }
    KVStateMachine& stateMachine(NodeId node) { return *nodes_.at(node).stateMachine; }
    FakeClock& clock() { return clock_; }
    FakeTransport& network() { return net_; }
    bool alive(NodeId node) const {
        const auto found = nodes_.find(node);
        return found != nodes_.end() && found->second.alive;
    }

    const std::string& failure() const { return failure_; }
    bool ok() const { return failure_.empty(); }

    /// 检查每个节点已提交前缀与全局记录一致；测试可主动调用。
    void checkAll() {
        for (auto& pair : nodes_) {
            if (!pair.second.alive || !pair.second.core) {
                continue;
            }
            checkNode(pair.second);
            if (!failure_.empty()) {
                return;
            }
        }
    }

private:
    struct Node {
        NodeId id = 0;
        std::unique_ptr<Storage> storage;
        std::unique_ptr<KVStateMachine> stateMachine;
        std::unique_ptr<RaftCore> core;
        bool alive = true;
        Index lastCommit = 0;
    };

    static std::uint64_t seedFor(std::uint64_t seed, std::uint64_t salt) {
        return seed * 0x9e3779b97f4a7c15ULL + salt;
    }

    void createCore(NodeId id) {
        RaftConfig config;
        config.nodeId = id;
        for (int i = 1; i <= options_.nodes; ++i) {
            const NodeId peer = static_cast<NodeId>(i);
            if (peer != id) {
                config.peers.push_back(peer);
            }
        }
        config.heartbeatInterval = options_.heartbeat;
        config.electionTimeoutMin = options_.electionMin;
        config.electionTimeoutMax = options_.electionMax;
        config.randomSeed = seedFor(options_.seed, id);
        config.snapshotThreshold = options_.snapshotThreshold;
        config.snapshotData = [this, id]() -> StatusOr<std::string> {
            return nodes_.at(id).stateMachine->serializeSnapshot();
        };
        config.restoreSnapshot = [this, id](const std::string& data) {
            return nodes_.at(id).stateMachine->restoreSnapshot(data);
        };

        auto core = RaftCore::create(
            config, *nodes_.at(id).storage, net_, clock_,
            [this, id](const proto::LogEntry& entry) { onApply(id, entry); });
        if (core.status() != Status::Ok) {
            throw std::runtime_error("failed to create RaftCore in simulation");
        }
        nodes_.at(id).core = std::move(core).value();
    }

    void onApply(NodeId id, const proto::LogEntry& entry) {
        Node& node = nodes_.at(id);
        if (!node.stateMachine) {
            fail("apply on missing state machine");
            return;
        }
        if (entry.payload_case() == proto::LogEntry::kNoop) {
            if (node.stateMachine->applyNoop(entry.index()) != Status::Ok) {
                fail("non-contiguous noop apply at node " + std::to_string(id));
                return;
            }
        } else if (entry.payload_case() == proto::LogEntry::kCommand) {
            node.stateMachine->apply(entry.index(), entry.command());
        } else {
            fail("log entry without payload");
            return;
        }

        const std::string bytes = entry.SerializeAsString();
        auto existing = applied_.find(entry.index());
        if (existing == applied_.end()) {
            applied_.emplace(entry.index(), bytes);
        } else if (existing->second != bytes) {
            fail("same applied index produced different entries at index " +
                 std::to_string(entry.index()));
        }
    }

    void checkNode(Node& node) {
        const RaftCore& core = *node.core;
        if (core.failed()) {
            fail("node " + std::to_string(node.id) + " entered failed state");
            return;
        }
        if (core.lastApplied() > core.commitIndex()) {
            fail("node " + std::to_string(node.id) + " applied beyond commit");
            return;
        }
        if (core.role() == Role::Leader) {
            const Term term = core.currentTerm();
            auto inserted = leaderForTerm_.emplace(term, node.id);
            if (!inserted.second && inserted.first->second != node.id) {
                fail("two leaders in term " + std::to_string(term));
                return;
            }
        }
        if (node.lastCommit > core.commitIndex()) {
            fail("node " + std::to_string(node.id) + " commit index regressed");
            return;
        }
        // 提交索引推进时，逐条和全局首次提交记录比对，直接捕获日志覆写。
        for (Index index = node.lastCommit + 1; index <= core.commitIndex(); ++index) {
            auto entry = core.log().entryAt(index);
            if (entry.status() != Status::Ok) {
                // 快照边界之前的已提交前缀已由快照承载，不再逐条比对。
                if (index <= core.log().snapshotMeta().lastIncludedIndex) {
                    continue;
                }
                fail("committed entry missing at index " + std::to_string(index));
                return;
            }
            const std::string bytes = entry.value().SerializeAsString();
            auto existing = committed_.find(index);
            if (existing == committed_.end()) {
                committed_.emplace(index, bytes);
            } else if (existing->second != bytes) {
                fail("committed entry overwritten at index " + std::to_string(index));
                return;
            }
        }
        node.lastCommit = core.commitIndex();
    }

    void fail(const std::string& reason) {
        if (failure_.empty()) {
            failure_ = reason;
        }
    }

    Options options_;
    FakeClock clock_;
    FakeTransport net_;
    std::map<NodeId, Node> nodes_;
    std::map<Index, std::string> committed_;
    std::map<Index, std::string> applied_;
    std::map<Term, NodeId> leaderForTerm_;
    std::string failure_;
};

}  // namespace sim
}  // namespace statekv
