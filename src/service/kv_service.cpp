/**
 * @file kv_service.cpp
 * @brief 实现有界命令队列、单 worker 顺序 apply 与关停排空。
 */

#include "statekv/service/kv_service.h"

#include <atomic>
#include <condition_variable>
#include <deque>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>

namespace statekv {

struct KVService::Impl {
    struct Item {
        std::string command;
        Completion completion;
    };

    KVStateMachine& state_machine;
    ServiceOptions options;
    std::mutex mutex;
    std::condition_variable condition;
    std::deque<Item> items;
    std::size_t pending_bytes = 0;
    bool closing = false;
    std::atomic<bool> fatal{false};
    std::mutex stop_mutex;
    bool stopped = false;
    std::thread worker;

    Impl(KVStateMachine& machine, ServiceOptions service_options)
        : state_machine(machine), options(service_options), worker([this] { run(); }) {}

    ~Impl() { stop(); }

    Status trySubmit(std::string command, Completion completion) {
        const std::size_t bytes = command.size();
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (closing) {
                return Status::Unavailable;
            }
            if (items.size() >= options.max_pending || bytes > options.max_pending_bytes ||
                pending_bytes > options.max_pending_bytes - bytes) {
                return Status::Busy;
            }
            items.push_back(Item{std::move(command), std::move(completion)});
            pending_bytes += bytes;
        }
        condition.notify_one();
        return Status::Ok;
    }

    void stop() {
        std::lock_guard<std::mutex> stop_lock(stop_mutex);
        if (stopped) {
            return;
        }
        stopped = true;
        {
            std::lock_guard<std::mutex> lock(mutex);
            closing = true;
        }
        condition.notify_all();
        if (worker.joinable()) {
            worker.join();
        }
    }

    // 内部失败后冻结进度。先关闭接入，再在锁外完成当前和已排队的请求。
    void fail(Item& current, Status cause) {
        std::deque<Item> rejected;
        {
            std::lock_guard<std::mutex> lock(mutex);
            closing = true;
            fatal.store(true, std::memory_order_release);
            rejected.swap(items);
            pending_bytes = 0;
        }
        if (current.completion) {
            current.completion(ApplyResult{cause, {}, 0});
        }
        for (auto& item : rejected) {
            if (item.completion) {
                item.completion(ApplyResult{Status::Unavailable, {}, 0});
            }
        }
    }

    void run() {
        for (;;) {
            Item item;
            {
                std::unique_lock<std::mutex> lock(mutex);
                condition.wait(lock, [this] { return closing || !items.empty(); });
                if (items.empty()) {
                    break;
                }
                item = std::move(items.front());
                items.pop_front();
                pending_bytes -= item.command.size();
            }

            const Index index = state_machine.appliedIndex() + 1;
            auto applied = state_machine.apply(index, item.command);
            if (applied.status() != Status::Ok) {
                fail(item, applied.status());
                return;
            }
            if (item.completion) {
                item.completion(applied.value());
            }
        }
    }
};

KVService::KVService(KVStateMachine& state_machine, ServiceOptions options)
    : impl_(std::make_unique<Impl>(state_machine, options)) {}

KVService::~KVService() { stop(); }

SubmitOutcome KVService::trySubmit(std::string command, Completion completion) {
    return SubmitOutcome{impl_->trySubmit(std::move(command), std::move(completion)), 0};
}

bool KVService::hasFatalError() const noexcept {
    return impl_->fatal.load(std::memory_order_acquire);
}

void KVService::stop() { impl_->stop(); }

}  // namespace statekv
