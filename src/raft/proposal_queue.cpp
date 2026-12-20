#include "proposal_queue.h"

#include <utility>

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
        bytes_ += size;
    }
    available_.notify_one();
    changed_.notify_one();
    return Status::Ok;
}

bool ProposalQueue::take(Item& item) {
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
            return true;
        }
        // 队列中超时的命令还未提案，可以直接拒绝。
        lock.unlock();
        finish(item.id, ApplyResult{Status::Timeout, {}, 0, 0});
        lock.lock();
    }
}

void ProposalQueue::finish(Attempt id, const ApplyResult& result) {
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
        bytes_ -= it->second.bytes;
        pending_.erase(it);
    }
    if (callback) {
        if (expired) {
            callback(ApplyResult{Status::Timeout, {}, 0, 0});
        } else {
            callback(result);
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
