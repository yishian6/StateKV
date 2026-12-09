/**
 * @file status.h
 * @brief 定义公共状态码和带错误状态的返回值。
 */

#pragma once

#include <optional>
#include <stdexcept>
#include <utility>

namespace statekv {

/// 内部状态码。其顺序独立于 Protobuf 的线上枚举。
enum class Status {
    Ok,
    NotFound,
    Conflict,
    NotLeader,
    Timeout,  ///< 等待超时，业务操作可能已经生效。
    Busy,
    InvalidRequest,
    Unavailable,
    StaleRequest,
    Corruption,  ///< 数据格式、内容或校验和不符合预期。
};

/** @brief 成功时持有值，失败时只保留错误状态。 */
template <typename T>
class StatusOr {
public:
    /**
     * @param status 失败状态。
     * @throws std::invalid_argument 传入 Ok，但没有提供值。
     */
    explicit StatusOr(Status status) : status_(status) {
        if (status == Status::Ok) {
            throw std::invalid_argument("successful StatusOr requires a value");
        }
    }

    /** @param value 成功结果，由 StatusOr 持有。 */
    explicit StatusOr(T value) : status_(Status::Ok), value_(std::move(value)) {}

    Status status() const noexcept { return status_; }
    /** @throws std::bad_optional_access 当前结果为错误。 */
    const T& value() const& { return value_.value(); }
    /**
     * @brief 提供移动结果的访问路径。返回引用依赖 StatusOr 的生命周期。
     * @throws std::bad_optional_access 当前结果为错误。
     */
    T&& value() && { return std::move(value_).value(); }

private:
    Status status_;
    std::optional<T> value_;
};

}  // namespace statekv
