/**
 * @file blocking_gate.h
 * @brief 测试用批次写入闸门，用于把 apply 阻塞在指定阶段。
 */

#pragma once

#include <condition_variable>
#include <mutex>

#include "statekv/common/status.h"

namespace statekv::test {

class BlockingGate {
public:
    /// 在 before_batch_write 注入点中调用；第一次调用会通知已进入并等待放行。
    Status beforeWrite() {
        std::unique_lock<std::mutex> lock(mutex_);
        entered_ = true;
        cv_.notify_all();
        cv_.wait(lock, [this] { return open_; });
        return Status::Ok;
    }

    void waitEntered() {
        std::unique_lock<std::mutex> lock(mutex_);
        cv_.wait(lock, [this] { return entered_; });
    }

    void open() {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            open_ = true;
        }
        cv_.notify_all();
    }

private:
    std::mutex mutex_;
    std::condition_variable cv_;
    bool entered_ = false;
    bool open_ = false;
};

}  // namespace statekv::test
