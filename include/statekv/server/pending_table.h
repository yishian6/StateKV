#pragma once

#include <chrono>
#include <map>
#include <optional>
#include "statekv/net/rpc.h"

namespace statekv::server {

using Deadline = std::chrono::steady_clock::time_point;

struct Waiter {
    Term term;
    net::ConnectionToken token;
    Deadline deadline;
};

// 只在 Raft 线程访问。索引相同但任期不同的日志不能完成旧请求。
class PendingTable {
public:
    explicit PendingTable(std::size_t limit) : limit_(limit) {}
    bool full() const { return entries_.size() >= limit_; }
    bool add(Index index, Waiter waiter) {
        return !full() && entries_.emplace(index, std::move(waiter)).second;
    }

    std::optional<Waiter> take(Index index, Term term) {
        auto it = entries_.find(index);
        if (it == entries_.end() || it->second.term != term) {
            return std::nullopt;
        }
        auto result = std::move(it->second);
        entries_.erase(it);
        return result;
    }

    template<class Complete>
    void sweep(Deadline now, Term term, proto::KvStatus state, Complete complete) {
        for (auto it = entries_.begin(); it != entries_.end();) {
            const auto& waiter = it->second;
            auto status = state;
            if (status == proto::KV_STATUS_OK && waiter.term != term) {
                status = proto::KV_STATUS_NOT_LEADER;
            }
            if (status == proto::KV_STATUS_OK && waiter.deadline <= now) {
                status = proto::KV_STATUS_TIMEOUT;
            }
            if (waiter.token.connection.expired()) {
                it = entries_.erase(it);
            } else if (status != proto::KV_STATUS_OK) {
                complete(waiter.token, status);
                it = entries_.erase(it);
            } else {
                ++it;
            }
        }
    }

private:
    std::size_t limit_;
    std::map<Index, Waiter> entries_;
};
}  // namespace statekv::server
