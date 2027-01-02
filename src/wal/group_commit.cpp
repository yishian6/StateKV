#include "wal/group_commit.h"

#include <stdexcept>
#include <utility>

namespace statekv {

GroupCommitWriter::GroupCommitWriter(std::unique_ptr<SegmentedWal> wal, std::size_t max_entries)
    : wal_(std::move(wal)), max_entries_(max_entries) {
    if (!wal_ || !max_entries || max_entries > SegmentedWal::kGroupEntries)
        throw std::invalid_argument("invalid WAL group commit options");
    worker_ = std::thread(&GroupCommitWriter::run, this);
}

GroupCommitWriter::~GroupCommitWriter() { close(); }

std::future<StatusOr<Index>> GroupCommitWriter::submit(WalEntry entry) {
    std::promise<StatusOr<Index>> result;
    auto future = result.get_future();
    const auto size = entry.payload.size();
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (closed_) {
            result.set_value(StatusOr<Index>(Status::Unavailable));
        } else if (size > SegmentedWal::kGroupBytes) {
            result.set_value(StatusOr<Index>(Status::InvalidRequest));
        } else if (queue_.size() >= 4 * SegmentedWal::kGroupEntries ||
                   size > 4 * SegmentedWal::kGroupBytes - queued_bytes_) {
            result.set_value(StatusOr<Index>(Status::Busy));
        } else {
            queue_.push_back({std::move(entry), Clock::now() + std::chrono::microseconds(200),
                              std::move(result)});
            queued_bytes_ += size;
            // 首条启动计时，之后仅在达到封批条件时唤醒唯一写线程。
            if (queue_.size() == 1 || queue_.size() == max_entries_ ||
                (queued_bytes_ >= SegmentedWal::kGroupBytes &&
                 queued_bytes_ - size < SegmentedWal::kGroupBytes))
                changed_.notify_one();
        }
    }
    return future;
}

void GroupCommitWriter::close() {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        closed_ = true;
    }
    changed_.notify_one();
    if (worker_.joinable()) worker_.join();
}

void GroupCommitWriter::run() {
    std::vector<WalEntry> batch;
    std::vector<std::promise<StatusOr<Index>>> replies;
    batch.reserve(max_entries_);
    replies.reserve(max_entries_);
    for (;;) {
        batch.clear();
        replies.clear();
        {
            std::unique_lock<std::mutex> lock(mutex_);
            changed_.wait(lock, [&] { return closed_ || !queue_.empty(); });
            if (queue_.empty()) return;
            // 以最早入队时间为准，后续到达不能延长凑批窗口。
            const auto deadline = queue_.front().deadline;
            changed_.wait_until(lock, deadline, [&] {
                return closed_ || queue_.size() >= max_entries_ ||
                       queued_bytes_ >= SegmentedWal::kGroupBytes;
            });
            auto remaining = SegmentedWal::kGroupBytes;
            while (!queue_.empty() && batch.size() < max_entries_) {
                auto& next = queue_.front();
                const auto size = next.entry.payload.size();
                if (size > remaining) break;
                remaining -= size;
                queued_bytes_ -= size;
                batch.push_back(std::move(next.entry));
                replies.push_back(std::move(next.result));
                queue_.pop_front();
            }
        }
        const auto first = wal_->appendBatch(batch);
        if (first.status() != Status::Ok) {
            std::deque<Pending> rejected;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                closed_ = true;
                rejected.swap(queue_);
                queued_bytes_ = 0;
            }
            for (auto& reply : replies) reply.set_value(first);
            for (auto& pending : rejected)
                pending.result.set_value(StatusOr<Index>(Status::Unavailable));
            return;
        }
        for (std::size_t i = 0; i < replies.size(); ++i)
            replies[i].set_value(StatusOr<Index>(first.value() + i));
    }
}

}  // namespace statekv
