#include "../common/write_trace.h"
#include "proposal_queue.h"

#include <algorithm>
#include <utility>
#include "wal/segmented_wal.h"

namespace statekv {

ProposalQueue::ProposalQueue(ServiceOptions limits, std::chrono::milliseconds timeout)
    : limits_(limits), timeout_(timeout), timer_([this] { expire(); }) {}

ProposalQueue::~ProposalQueue() { close(); }

Status ProposalQueue::submit(std::string command, CommandService::Completion callback) {
    const auto size = command.size();
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (closed_ || next_ == 0) {
            return Status::Unavailable;
        }
        if (pending_.size() >= limits_.max_pending || size > limits_.max_pending_bytes - bytes_) {
            return Status::Busy;
        }
        const auto id = next_++;
        pending_.emplace(id, Pending{Clock::now() + timeout_, size, std::move(callback)});
        queue_.push_back(Item{id, std::move(command)});
        trace::mark('Q', id, queue_.size());
        bytes_ += size;
    }
    available_.notify_one();
    changed_.notify_one();
    return Status::Ok;
}

bool ProposalQueue::take(Item& item, std::vector<Item>* extra) {
    if (extra) extra->clear();
    std::unique_lock<std::mutex> lock(mutex_);
    for (;;) {
        available_.wait(lock, [this] { return closed_ || !queue_.empty(); });
        if (closed_) {
            return false;
        }
        item = std::move(queue_.front());
        queue_.pop_front();
        auto it = pending_.find(item.id);
        if (it != pending_.end() && Clock::now() < it->second.deadline) {
            trace::mark('T', item.id);
            if (extra) drainLocked(item, *extra);
            return true;
        }
        // 队列中超时的命令还未提案，可以直接拒绝。
        lock.unlock();
        finish(item.id, ApplyResult{Status::Timeout, {}, 0, 0});
        lock.lock();
    }
}

std::vector<ProposalQueue::Item> ProposalQueue::drainAfter(const Item& first) {
    std::vector<Item> extra;
    std::lock_guard<std::mutex> lock(mutex_);
    drainLocked(first, extra);
    return extra;
}

void ProposalQueue::drainLocked(const Item& first, std::vector<Item>& extra) {
    constexpr auto prefix = sizeof(std::uint32_t);
    if (closed_ || queue_.empty() || first.command.size() > SegmentedWal::kGroupBytes - prefix)
        return;
    auto remaining = SegmentedWal::kGroupBytes - prefix - first.command.size();
    extra.reserve(std::min(queue_.size(), SegmentedWal::kGroupEntries - 1));
    while (!queue_.empty() && extra.size() < SegmentedWal::kGroupEntries - 1) {
        auto& next = queue_.front();
        if (remaining < prefix || next.command.size() > remaining - prefix) break;
        // 过期队首留给 take 统一完成，避免在锁内回调或越过队首。
        const auto it = pending_.find(next.id);
        if (it == pending_.end() || Clock::now() >= it->second.deadline) break;
        remaining -= prefix + next.command.size();
        extra.push_back(std::move(next));
        queue_.pop_front();
    }
}

bool ProposalQueue::bind(Attempt id, Term term, Index index) {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto it = pending_.find(id);
    if (!term || !index || it == pending_.end() || it->second.position.first ||
        (!queue_.empty() && id >= queue_.front().id)) return false;
    const Position position{term, index};
    if (!positions_.emplace(position, id).second) return false;
    it->second.position = position;
    has_positions_.store(true, std::memory_order_release);
    return true;
}

void ProposalQueue::recordApplied(Term term, Index index, const ApplyResult& result) {
    // bind 在 NuRaft 发布预提交索引之前完成。无在途批次时单条应用无需取队列锁。
    if (!has_positions_.load(std::memory_order_acquire)) return;
    std::lock_guard<std::mutex> lock(mutex_);
    const auto pos = positions_.find({term, index});
    if (pos == positions_.end()) return;
    auto& pending = pending_.at(pos->second);
    if (pending.callback && !pending.applied) pending.applied = result;
}

void ProposalQueue::finishBatch(const std::vector<Attempt>& ids, Status status) {
    const ApplyResult fallback{status == Status::Ok ? Status::Unavailable : status, {}, 0, 0};
    for (const auto id : ids) complete(id, fallback, status == Status::Ok);
}

void ProposalQueue::finish(Attempt id, const ApplyResult& result) {
    complete(id, result, false);
}

void ProposalQueue::complete(Attempt id, const ApplyResult& result, bool use_applied) {
    std::optional<ApplyResult> applied;
    CommandService::Completion callback;
    bool expired = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = pending_.find(id);
        if (it == pending_.end()) {
            return;
        }
        expired = Clock::now() >= it->second.deadline;
        callback = std::move(it->second.callback);
        if (it->second.position.first) {
            positions_.erase(it->second.position);
            if (positions_.empty()) has_positions_.store(false, std::memory_order_release);
        }
        if (use_applied) applied = std::move(it->second.applied);
        bytes_ -= it->second.bytes;
        pending_.erase(it);
    }
    trace::mark('F', id);
    if (callback) {
        if (expired) {
            callback(ApplyResult{Status::Timeout, {}, 0, 0});
        } else {
            callback(applied ? *applied : result);
        }
    }
}

void ProposalQueue::expire() {
    // 固定超时且按同一把锁分配 ID，deadline 与 ID 同序。
    Attempt last = 0;
    std::unique_lock<std::mutex> lock(mutex_);
    while (!closed_) {
        auto it = pending_.upper_bound(last);
        if (it == pending_.end()) {
            changed_.wait(lock);
            continue;
        }
        const auto deadline = it->second.deadline;
        if (Clock::now() < deadline) {
            changed_.wait_until(lock, deadline);
            continue;
        }
        last = it->first;
        // 队列按 ID 顺序消费。仍在排队的命令可撤销，已出队的提案保留额度。
        auto callback = std::exchange(it->second.callback, {});
        if (!queue_.empty() && queue_.front().id == last) {
            queue_.pop_front();
            bytes_ -= it->second.bytes;
            pending_.erase(it);
        }
        lock.unlock();
        if (callback) {
            callback(ApplyResult{Status::Timeout, {}, 0, 0});
        }
        callback = {};
        lock.lock();
    }
}

void ProposalQueue::close() {
    std::map<Attempt, Pending> pending;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (closed_) {
            return;
        }
        closed_ = true;
        pending.swap(pending_);
        positions_.clear();
        has_positions_.store(false, std::memory_order_release);
        queue_.clear();
        bytes_ = 0;
    }
    available_.notify_all();
    changed_.notify_one();
    timer_.join();
    for (auto& pair : pending) {
        if (pair.second.callback) {
            pair.second.callback(ApplyResult{Status::Unavailable, {}, 0, 0});
        }
    }
}

}  // namespace statekv
