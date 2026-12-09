/**
 * @file unique_fd.h
 * @brief 封装 POSIX 文件描述符的独占所有权。
 */

#pragma once

#include <unistd.h>
#include <utility>

namespace statekv {

/** @brief 持有一个描述符，移动时将关闭责任转给接收者。 */
class UniqueFd {
public:
    /** @param fd 接管的描述符，-1 表示空句柄。 */
    explicit UniqueFd(int fd = -1) noexcept : fd_(fd) {}
    ~UniqueFd() { reset(); }

    UniqueFd(const UniqueFd&) = delete;
    UniqueFd& operator=(const UniqueFd&) = delete;

    /** @post other 为空，目标持有原描述符。 */
    UniqueFd(UniqueFd&& other) noexcept : fd_(other.release()) {}
    /** @brief 释放目标原有的描述符，再接管来源描述符。自移动时保持原状。 */
    UniqueFd& operator=(UniqueFd&& other) noexcept {
        if (this != &other) {
            reset(other.release());
        }
        return *this;
    }

    /** @brief 借用描述符，使用方不得关闭。 */
    int get() const noexcept { return fd_; }
    explicit operator bool() const noexcept { return fd_ >= 0; }
    /** @brief 转交描述符，调用方接管关闭责任。 */
    int release() noexcept { return std::exchange(fd_, -1); }

    /**
     * @brief 关闭旧描述符并接管新的描述符。传入当前描述符时保留原句柄。
     * @param fd 接管的描述符。默认值 -1 表示仅释放旧描述符。
     */
    void reset(int fd = -1) noexcept {
        if (fd_ >= 0 && fd_ != fd) {
            // Linux releases the descriptor even when close reports EINTR.
            ::close(fd_);
        }
        fd_ = fd;
    }

private:
    int fd_;
};

}  // namespace statekv
