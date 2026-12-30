#pragma once

#include <condition_variable>
#include <functional>
#include <mutex>
#include <thread>
#include <utility>

namespace statekv {

// 每节点一个槽位，含执行中的任务。关停只停止接收，已接收任务必须回调完毕。
class SnapshotWorker {
public:
    SnapshotWorker() : thread_([this] { run(); }) {}
    ~SnapshotWorker() { stop(); }

    bool submit(std::function<void()> task) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (closing_ || busy_ || !task) return false;
        busy_ = true;
        task_ = std::move(task);
        ready_.notify_one();
        return true;
    }

    bool busy() {
        std::lock_guard<std::mutex> lock(mutex_);
        return busy_;
    }

    void stop() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            closing_ = true;
        }
        ready_.notify_one();
        if (thread_.joinable()) thread_.join();
    }

private:
    void run() {
        std::unique_lock<std::mutex> lock(mutex_);
        for (;;) {
            ready_.wait(lock, [this] { return closing_ || task_; });
            if (!task_) return;
            auto task = std::exchange(task_, {});
            lock.unlock();
            task();
            lock.lock();
            busy_ = false;
        }
    }

    std::mutex mutex_;
    std::condition_variable ready_;
    bool closing_ = false;
    bool busy_ = false;
    std::function<void()> task_;
    std::thread thread_;
};

}  // namespace statekv
