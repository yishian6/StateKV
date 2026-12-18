#pragma once

#include <chrono>
#include <condition_variable>
#include <deque>
#include <map>
#include <mutex>
#include <thread>

#include "statekv/service/command_service.h"

namespace statekv {

// attempt 只标识本次等待。相同业务 ID 的两次 RPC 有独立的完成权。
class ProposalQueue {
public:
    using Attempt = std::uint64_t;
    struct Item {
        Attempt id;
        std::string command;
    };

    ProposalQueue(ServiceOptions limits, std::chrono::milliseconds timeout);
    ~ProposalQueue();
    Status submit(std::string command, CommandService::Completion callback);
    bool take(Item& item);
    void finish(Attempt id, const ApplyResult& result);
    // 节点所有者调用，停止接入并收回所有等待者；迟到的回调仍可安全调用 finish。
    void close();

private:
    using Clock = std::chrono::steady_clock;
    struct Pending {
        Clock::time_point deadline;
        std::size_t bytes;
        CommandService::Completion callback;
    };
    void expire();

    const ServiceOptions limits_;
    const std::chrono::milliseconds timeout_;
    std::mutex mutex_;
    std::condition_variable available_;
    std::condition_variable changed_;
    bool closed_ = false;
    Attempt next_ = 1;
    std::size_t bytes_ = 0;
    std::deque<Item> queue_;
    std::map<Attempt, Pending> pending_;
    std::thread timer_;
};

}  // namespace statekv
