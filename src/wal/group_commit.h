#pragma once

#include <chrono>
#include <condition_variable>
#include <deque>
#include <future>
#include <mutex>
#include <thread>

#include "wal/segmented_wal.h"

namespace statekv {

/// 独立 WAL 的有界追加入口。唯一写线程持有日志，不接管 NuRaft 的确认。
class GroupCommitWriter {
public:
    /// 将 WAL 所有权移交给写线程。max_entries 在 [1,32]，1 表示不等待。
    explicit GroupCommitWriter(std::unique_ptr<SegmentedWal> wal,
                               std::size_t max_entries = SegmentedWal::kGroupEntries);
    ~GroupCommitWriter();

    /// 并发入队，按入队顺序分配索引。队满返回 Busy，关闭或失败返回 Unavailable。
    /// 仅同步完成后 future 才能返回索引。单条载荷最多 256 KiB。
    [[nodiscard]] std::future<StatusOr<Index>> submit(WalEntry entry);

    /// 由所有者调用。停止接入，立即封批并排空已接收的请求，等待写线程退出。
    void close();

private:
    using Clock = std::chrono::steady_clock;
    struct Pending {
        WalEntry entry;
        Clock::time_point deadline;
        std::promise<StatusOr<Index>> result;
    };
    void run();

    std::unique_ptr<SegmentedWal> wal_;
    const std::size_t max_entries_;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::deque<Pending> queue_;
    std::size_t queued_bytes_ = 0;
    bool closed_ = false;
    std::thread worker_;
};

}  // namespace statekv
