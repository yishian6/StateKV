/**
 * @file fakes.h
 * @brief 提供确定性模拟使用的时钟、网络与内存存储替身。
 */

#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "raft.pb.h"
#include "statekv/common/clock.h"
#include "statekv/common/status.h"
#include "statekv/common/types.h"
#include "statekv/raft/storage.h"
#include "statekv/raft/transport.h"

namespace statekv {
namespace sim {

/// 可确定性推进的固定种子随机数，避免依赖 std::random_device。
class Rng {
public:
    explicit Rng(std::uint64_t seed = 1) : state_(seed == 0 ? 0x9e3779b97f4a7c15ULL : seed) {}

    std::uint64_t next() {
        // splitmix64：实现简单，跨平台结果稳定。
        std::uint64_t z = (state_ += 0x9e3779b97f4a7c15ULL);
        z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
        z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
        return z ^ (z >> 31);
    }

    std::int64_t between(std::int64_t low, std::int64_t high) {
        if (high <= low) {
            return low;
        }
        const auto span = static_cast<std::uint64_t>(high - low + 1);
        return low + static_cast<std::int64_t>(next() % span);
    }

    /// @param percent 0–100 的整数概率，便于复现实验。
    bool chance(int percent) {
        if (percent <= 0) {
            return false;
        }
        if (percent >= 100) {
            return true;
        }
        return static_cast<int>(next() % 100) < percent;
    }

private:
    std::uint64_t state_;
};

/// 仅由模拟器推进的时钟；Clock 本身只读，推进接口保留给所有者。
class FakeClock final : public Clock {
public:
    std::chrono::steady_clock::time_point steadyNow() const override { return steady_; }
    std::chrono::system_clock::time_point wallNow() const override {
        return std::chrono::system_clock::time_point{} +
               std::chrono::duration_cast<std::chrono::system_clock::duration>(steady_.time_since_epoch());
    }

    void advance(std::chrono::milliseconds delta) { steady_ += delta; }
    void set(std::chrono::milliseconds sinceStart) {
        steady_ = std::chrono::steady_clock::time_point{} + sinceStart;
    }

private:
    std::chrono::steady_clock::time_point steady_{};
};

/**
 * @brief 可注入延迟、丢包、重复与分区的内存网络。
 * @details 消息按 (送达时间, 入队序号) 排序；分区在投递时判定，
 * 因此分区期间在途的消息也会被丢弃。
 */
class FakeTransport final : public Transport {
public:
    struct Settings {
        std::chrono::milliseconds minLatency{5};
        std::chrono::milliseconds maxLatency{20};
        int dropPercent = 0;
        int duplicatePercent = 0;
    };

    FakeTransport(FakeClock& clock, std::uint64_t seed) : clock_(clock), rng_(seed) {}

    void send(NodeId peer, proto::Envelope message) override {
        if (message.from() == 0 || peer == 0) {
            return;
        }
        if (blocked(message.from(), peer)) {
            ++dropped_;
            return;
        }
        if (rng_.chance(settings_.dropPercent)) {
            ++dropped_;
            return;
        }
        enqueue(peer, message);
        if (rng_.chance(settings_.duplicatePercent)) {
            enqueue(peer, message);
        }
    }

    /// @brief 投递所有已到期的消息；回调按确定性顺序执行。
    void deliverDue(std::chrono::steady_clock::time_point now,
                    const std::function<void(NodeId, const proto::Envelope&)>& deliver) {
        while (true) {
            std::size_t best = queue_.size();
            for (std::size_t i = 0; i < queue_.size(); ++i) {
                if (queue_[i].due > now) {
                    continue;
                }
                if (best == queue_.size() || queue_[i].due < queue_[best].due ||
                    (queue_[i].due == queue_[best].due && queue_[i].seq < queue_[best].seq)) {
                    best = i;
                }
            }
            if (best == queue_.size()) {
                return;
            }
            Pending pending = queue_[best];
            queue_.erase(queue_.begin() + static_cast<std::ptrdiff_t>(best));
            if (!blocked(pending.message.from(), pending.to)) {
                deliver(pending.to, pending.message);
            } else {
                ++dropped_;
            }
        }
    }

    void block(NodeId a, NodeId b) { partitions_.insert(key(a, b)); }
    void unblock(NodeId a, NodeId b) { partitions_.erase(key(a, b)); }
    void clearPartitions() { partitions_.clear(); }
    bool blocked(NodeId a, NodeId b) const {
        return partitions_.count(key(a, b)) != 0 || partitions_.count(key(b, a)) != 0;
    }

    Settings& settings() { return settings_; }
    const Settings& settings() const { return settings_; }
    std::size_t inflight() const { return queue_.size(); }
    std::size_t dropped() const { return dropped_; }

private:
    struct Pending {
        std::chrono::steady_clock::time_point due;
        std::uint64_t seq;
        NodeId to;
        proto::Envelope message;
    };

    static std::pair<NodeId, NodeId> key(NodeId a, NodeId b) {
        return a < b ? std::make_pair(a, b) : std::make_pair(b, a);
    }

    void enqueue(NodeId peer, const proto::Envelope& message) {
        auto latency = std::chrono::milliseconds(
            rng_.between(settings_.minLatency.count(), settings_.maxLatency.count()));
        queue_.push_back(Pending{clock_.steadyNow() + latency, nextSeq_++, peer, message});
    }

    FakeClock& clock_;
    Rng rng_;
    Settings settings_;
    std::vector<Pending> queue_;
    std::set<std::pair<NodeId, NodeId>> partitions_;
    std::uint64_t nextSeq_ = 1;
    std::size_t dropped_ = 0;
};

/// 内存版 Storage：语义完整但绝不提供真实崩溃安全承诺。
class FakeStorage final : public Storage {
public:
    Status saveHardState(const HardState& hardState) override {
        if (failWrites_) {
            return Status::Unavailable;
        }
        hardState_ = hardState;
        ++writes_;
        return Status::Ok;
    }

    Status appendBatch(Index truncateFrom, const std::vector<proto::LogEntry>& entries) override {
        if (failWrites_) {
            return Status::Unavailable;
        }
        const Index base = snapshot_.meta.lastIncludedIndex;
        const Index last = entries_.empty() ? base : entries_.back().index();

        // step.1 先完整校验批次，任何非法输入都不能留下“已截断但未追加”的中间状态。
        if (truncateFrom != 0) {
            if (truncateFrom <= base) {
                return Status::Corruption;
            }
            // 允许在末尾追加，但不允许留下索引空洞。
            if (truncateFrom > last && truncateFrom - last != 1) {
                return Status::Corruption;
            }
        }
        const Index appendAt = truncateFrom != 0 ? truncateFrom : last + 1;
        Term previous = 0;
        if (truncateFrom != 0) {
            if (truncateFrom - 1 == base) {
                previous = snapshot_.meta.lastIncludedTerm;
            } else if (truncateFrom - 1 > base) {
                previous = entries_[truncateFrom - 1 - base - 1].term();
            }
        } else if (!entries_.empty()) {
            previous = entries_.back().term();
        } else {
            previous = snapshot_.meta.lastIncludedTerm;
        }
        Index expected = appendAt;
        for (const auto& entry : entries) {
            if (entry.index() != expected || entry.term() == 0 || entry.term() < previous) {
                return Status::Corruption;
            }
            expected = entry.index() + 1;
            previous = entry.term();
        }

        // step.2 校验通过后再截断并追加。
        if (truncateFrom != 0) {
            entries_.erase(std::remove_if(entries_.begin(), entries_.end(),
                                          [truncateFrom](const proto::LogEntry& entry) {
                                              return entry.index() >= truncateFrom;
                                          }),
                           entries_.end());
        }
        entries_.insert(entries_.end(), entries.begin(), entries.end());
        ++writes_;
        return Status::Ok;
    }

    Status saveSnapshot(const Snapshot& snapshot,
                        const std::vector<proto::LogEntry>& retained) override {
        if (failWrites_) {
            return Status::Unavailable;
        }
        Index expected = snapshot.meta.lastIncludedIndex + 1;
        for (const auto& entry : retained) {
            if (entry.index() != expected || entry.term() == 0) {
                return Status::Corruption;
            }
            expected = entry.index() + 1;
        }
        snapshot_ = snapshot;
        entries_ = retained;
        ++writes_;
        return Status::Ok;
    }

    StatusOr<RecoveryState> recover() override {
        RecoveryState state;
        state.hardState = hardState_;
        state.snapshot = snapshot_;
        state.entries = entries_;
        return StatusOr<RecoveryState>(std::move(state));
    }

    void setFailWrites(bool fail) { failWrites_ = fail; }
    bool failWrites() const { return failWrites_; }
    const HardState& hardState() const { return hardState_; }
    const Snapshot& snapshot() const { return snapshot_; }
    const std::vector<proto::LogEntry>& entries() const { return entries_; }
    std::size_t writes() const { return writes_; }

    /// 供用例预置“崩溃前”的持久化内容，不经过一致性检查。
    void seed(HardState hardState, Snapshot snapshot, std::vector<proto::LogEntry> entries) {
        hardState_ = hardState;
        snapshot_ = std::move(snapshot);
        entries_ = std::move(entries);
    }

private:
    HardState hardState_;
    Snapshot snapshot_;
    std::vector<proto::LogEntry> entries_;
    bool failWrites_ = false;
    std::size_t writes_ = 0;
};

}  // namespace sim
}  // namespace statekv
