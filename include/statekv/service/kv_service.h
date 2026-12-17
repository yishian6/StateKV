/**
 * @file kv_service.h
 * @brief 定义服务核心：有界接收已校验命令，由单个 worker 按序 apply 并完成请求。
 */

#pragma once

#include <cstddef>
#include <functional>
#include <memory>
#include <string>

#include "statekv/common/status.h"
#include "statekv/kv/state_machine.h"

namespace statekv {

/// 队列预算；达到任一上限后 trySubmit 立即失败，由调用方返回 BUSY。
struct ServiceOptions {
    std::size_t max_pending = 1024;
    std::size_t max_pending_bytes = 16U * 1024U * 1024U;
};

/**
 * @brief 单进程直接应用模式的请求执行器。
 *
 * 提交线程只做 TrySubmit；worker 是运行期间唯一访问 KVStateMachine 的线程。
 * worker 在 apply 后或故障终止时恰好完成一次回调。回调不得在 worker 内调用 stop。
 */
class KVService {
public:
    using Completion = std::function<void(const ApplyResult&)>;

    KVService(KVStateMachine& state_machine, ServiceOptions options);
    ~KVService();
    KVService(const KVService&) = delete;
    KVService& operator=(const KVService&) = delete;

    /**
     * @brief 尝试提交一条已编码命令。
     * @return Ok 表示已入队；容量不足返回 Busy，关闭或内部故障返回 Unavailable。
     *         拒绝时不会调用 completion，响应由提交方负责。
     * @note 可从多个网络线程并发调用；本方法不等待 worker。
     */
    [[nodiscard]] Status trySubmit(std::string command, Completion completion);

    /// 是否因内部 apply 失败进入不可恢复状态；正常 stop 不算失败。
    bool hasFatalError() const noexcept;

    /**
     * @brief 停止接收新命令，排空已入队命令并等待 worker 退出。
     * @note 幂等；调用返回后所有已受理请求的 completion 都已执行完。
     */
    void stop();

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace statekv
