/**
 * @file clock.h
 * @brief 分离可注入的单调时钟与墙钟，供定时调度和确定性模拟使用。
 */

#pragma once

#include <chrono>

namespace statekv {

/** @brief 让调用方可在模拟中独立控制定时与现实时间。 */
class Clock {
public:
    virtual ~Clock() = default;
    /** @brief 单调时间，用于计算超时与间隔。 */
    virtual std::chrono::steady_clock::time_point steadyNow() const = 0;
    /** @brief 系统墙钟，可能随系统校时跳变。 */
    virtual std::chrono::system_clock::time_point wallNow() const = 0;
};

/// 生产环境时钟。模拟可以注入 Clock 的其他实现。
class SystemClock final : public Clock {
public:
    std::chrono::steady_clock::time_point steadyNow() const override {
        return std::chrono::steady_clock::now();
    }

    std::chrono::system_clock::time_point wallNow() const override {
        return std::chrono::system_clock::now();
    }
};

}  // namespace statekv
