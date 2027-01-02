#pragma once
#include "raft/group_proposal.h"
#include <chrono>
#include <filesystem>
#include <future>
#include <thread>
#include <cstdio>
#include <cstdlib>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace statekv {
// 第一条已预留、尚未进入 WAL。此时 DiskLogStore 的互斥锁已经释放，
// 让另一线程通过真实配置接口竞争 Raft 主锁。保持原优先级和成员不变。
struct ConfigRace {
    using Result = nuraft::raft_server::PrioritySetResult;
    std::future<Result> change;
    nuraft::ulong first = 0;
    bool blocked = false;

    void start(nuraft::raft_server& raft, nuraft::ulong index) {
        first = index;
        const auto id = raft.get_id();
        const auto priority = raft.get_srv_config(id)->get_priority();
        std::promise<void> started;
        auto ready = started.get_future();
        change = std::async(std::launch::async, [&raft, id, priority, signal = std::move(started)]() mutable {
            signal.set_value();
            return raft.set_priority(id, priority);
        });
        ready.wait();
        blocked = change.wait_for(std::chrono::milliseconds(40)) == std::future_status::timeout &&
                  raft.get_last_log_idx() == first - 1;
    }

    void verify(nuraft::raft_server& raft, std::size_t count) {
        if (!change.valid() || change.get() != Result::SET || !blocked ||
            raft.get_last_log_idx() != first + count)
            throw std::runtime_error("configuration interleaved with batch");
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        while (raft.get_committed_log_idx() < first + count ||
               raft.get_config()->get_log_idx() != first + count) {
            if (std::chrono::steady_clock::now() >= deadline)
                throw std::runtime_error("configuration not committed after batch");
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        std::fprintf(stderr, "config_probe blocked=1 committed_after_batch=1\n");
    }
};

inline bool sharedProbeEnabled() {
    const auto* mode = std::getenv("SKV_BATCH_FAULT");
    return mode && std::string_view(mode).find("group_") == 0;
}

namespace hooks {
// 测试在首条出队后控制取批时机。计数只属于本线程的当前批。
inline constexpr bool drainOnTake = false;
inline thread_local unsigned syncs = 0;

struct Batch {
    bool drain;
    bool race = false;
    ConfigRace config;

    bool prepare(ProposalQueue& queue, const ProposalQueue::Item& first,
                 std::vector<ProposalQueue::Item>& extra) {
        extra.clear();
        syncs = 0;
        const auto* trigger = std::getenv("SKV_TRIGGER");
        const auto* mode = std::getenv("SKV_BATCH_FAULT");
        drain = mode && std::string_view(mode) == "group_drain";
        const bool triggered = trigger && std::rename(trigger, (std::string(trigger) + ".hit").c_str()) == 0;
        if (!drain && !triggered) return true;
        race = mode && std::string_view(mode) == "group_config";
        // 测试控制器暂停消费者以制造积压。正常取批没有等待窗口。
        if (drain && triggered) {
            const auto release = std::string(trigger) + ".release";
            const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
            while (!std::filesystem::exists(release)) {
                if (std::chrono::steady_clock::now() >= deadline)
                    throw std::runtime_error("drain gate timeout");
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
            }
        }
        if (drain) {
            extra = queue.drainAfter(first);
        } else {
            while (extra.size() < 2) {
                ProposalQueue::Item next;
                if (!queue.take(next)) return false;  // close 已接管所有等待者。
                extra.push_back(std::move(next));
            }
        }
        return true;
    }

    bool bypassGroupCommitForTest() const { return !sharedProbeEnabled(); }

    void bound(nuraft::raft_server& raft, std::size_t count, Index index) {
        if (race && count == 1) config.start(raft, index);
    }

    void appended(std::size_t records) {
        std::fprintf(stderr, "group_probe records=%zu syncs=%u\n", records, syncs);
    }

    void verify(nuraft::raft_server& raft, std::size_t count, std::size_t bound, bool mapped) {
        if (race) config.verify(raft, count);
        std::fprintf(stderr, "batch_probe bound=%zu valid=%d\n", bound, mapped);
    }
};
}  // namespace hooks
}  // namespace statekv
