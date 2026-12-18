/**
 * @file command_service.h
 * @brief 定义业务入口到共识/执行后端的提交接口。
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>

#include "statekv/common/status.h"
#include "statekv/kv/state_machine.h"

namespace statekv {

/// 队列预算；达到任一上限后提交立即失败。
struct ServiceOptions {
    std::size_t max_pending = 1024;
    std::size_t max_pending_bytes = 16U * 1024U * 1024U;
};

/// 一次提交的受理结果；实际业务结果通过 Completion 异步返回。
struct SubmitOutcome {
    Status status = Status::Ok;
    std::uint32_t leader_hint = 0;
};

/**
 * @brief 命令提交接口。
 *
 * 返回 Ok 时 completion 必须且只能被调用一次；返回非 Ok 时不得调用 completion，
 * 由调用方自行完成响应。异步换主等结果通过 ApplyResult.leader_hint 带回。
 */
class CommandService {
public:
    using Completion = std::function<void(const ApplyResult&)>;

    virtual ~CommandService() = default;
    [[nodiscard]] virtual SubmitOutcome trySubmit(std::string command,
                                                  Completion completion) = 0;
    virtual bool hasFatalError() const noexcept = 0;
};

}  // namespace statekv
