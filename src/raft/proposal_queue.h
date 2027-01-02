#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <map>
#include <mutex>
#include <thread>
#include <optional>
#include <vector>
#include <utility>

#include "statekv/service/command_service.h"

namespace statekv {

// attempt 只标识本次等待。相同业务 ID 的两次 RPC 有独立的完成权。
class ProposalQueue {
public:
    using Attempt = std::uint64_t;
    struct Item {
        Attempt id;
        std::string command;  // 写队列持有命令，ReadIndex 队列只持有已验证的 Key。
        std::size_t wire_bytes;
        std::chrono::steady_clock::time_point deadline{};
    };

    ProposalQueue(ServiceOptions limits, std::chrono::milliseconds timeout,
                  bool separate_reads = false);
    ~ProposalQueue();
    Status submit(std::string command, CommandService::Completion callback,
                  std::string read_key = {});
    bool take(Item& item, std::vector<Item>* extra = nullptr);
    bool takeReads(Item& first, std::vector<Item>& extra);
    /// 仅供故障探针在取出首条后暂停消费者，再收集积压。
    std::vector<Item> drainAfter(const Item& first);
    void finish(Attempt id, const ApplyResult& result);
    void finishReads(const std::vector<Attempt>& ids, const std::vector<ApplyResult>& results);
    /// 为已出队的请求绑定预提交位置。一个位置和一次尝试只能各绑定一次。
    [[nodiscard]] bool bind(Attempt id, Term term, Index index);
    /// 仅缓存对应位置的首次本地应用结果，不完成 RPC。
    void recordApplied(Term term, Index index, const ApplyResult& result);
    /// 批末通知只提供共识状态。成功时逐项取本地结果，缺失时返回 Unavailable。
    void finishBatch(const std::vector<Attempt>& ids, Status status);
    // 节点所有者调用，停止接入并收回所有等待者；迟到的回调仍可安全调用 finish。
    void close();

private:
    using Clock = std::chrono::steady_clock;
    using Position = std::pair<Term, Index>;
    struct Pending {
        Clock::time_point deadline;
        std::size_t bytes;
        CommandService::Completion callback;
        Position position{};
        std::optional<ApplyResult> applied{};
    };
    bool takeFrom(std::deque<Item>& queue, std::condition_variable& cv, Item& item,
                  std::vector<Item>* extra, std::size_t limit);
    void drainLocked(std::deque<Item>& queue, const Item& first, std::vector<Item>& extra, std::size_t limit);
    void expire();
    void complete(Attempt id, const ApplyResult& result, bool use_applied);

    const ServiceOptions limits_;
    const std::chrono::milliseconds timeout_;
    const bool separate_reads_;
    std::mutex mutex_;
    std::condition_variable available_;
    std::condition_variable reads_available_;
    std::condition_variable changed_;
    bool timer_idle_ = false;
    bool closed_ = false;
    Attempt next_ = 1;
    std::size_t bytes_ = 0;
    std::deque<Item> queue_;
    std::deque<Item> reads_;
    std::map<Attempt, Pending> pending_;
    std::map<Position, Attempt> positions_;
    std::atomic<bool> has_positions_{false};
    std::thread timer_;
};

}  // namespace statekv
