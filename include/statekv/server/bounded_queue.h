#pragma once

#include <cstddef>
#include <deque>
#include <mutex>
#include <optional>
#include <utility>

namespace statekv::server {

// 临界区只涉及队列本身。消费者拿到值后才执行 I/O 或 Raft 逻辑。
template<class T>
class BoundedQueue {
public:
    explicit BoundedQueue(std::size_t capacity) : capacity_(capacity) {}

    bool tryPush(T value) {
        std::lock_guard<std::mutex> guard(mutex_);
        if (items_.size() >= capacity_) {
            return false;
        }
        items_.push_back(std::move(value));
        return true;
    }

    std::optional<T> tryPop() {
        std::lock_guard<std::mutex> guard(mutex_);
        if (items_.empty()) {
            return std::nullopt;
        }
        T value = std::move(items_.front());
        items_.pop_front();
        return value;
    }

private:
    std::size_t capacity_;
    std::mutex mutex_;
    std::deque<T> items_;
};

}  // namespace statekv::server
