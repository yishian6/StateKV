/**
 * @file kv_state_machine.h
 * @brief 定义已提交日志的 KV 应用与快照接口。
 */

#pragma once

#include <cstddef>
#include <map>
#include <string>
#include <string_view>

#include "kv.pb.h"
#include "statekv/common/status.h"
#include "statekv/common/types.h"

namespace statekv {

/**
 * @brief 由 Raft 逻辑线程独占，按连续的已提交日志索引应用命令。
 * @details 同一索引和请求序列必须在每个副本上产生相同的状态和结果。
 * 本类只维护内存状态，不用本地时间裁决请求，也不负责日志刷盘。
 */
class KVStateMachine {
public:
    /// 服务端提案前与状态机应用时共用的格式检查。
    static bool validRequest(const proto::KvRequest& request);
    /**
     * @brief 应用业务命令并返回该请求的结果。
     * @param index 待应用的已提交索引，必须紧接 lastApplied()。
     * @param request 已写入日志的客户端请求。
     * @return 首次执行结果、重复请求的原始结果，或拒绝原因。
     * @note 索引合法时，业务拒绝也会推进应用进度。请求格式或序号
     * 校验失败时保留原有客户端记录。通过去重检查的读写结果会进入缓存。
     */
    proto::KvResponse apply(Index index, const proto::KvRequest& request);

    /**
     * @brief 消费一个已提交索引，不改动键值或客户端去重记录。
     * @param index 待应用索引，必须紧接 lastApplied()。
     * @return 索引连续时返回 Ok，否则返回 InvalidRequest 并保留进度。
     */
    Status applyNoop(Index index);
    /** @brief 已应用的日志边界，也是恢复后确定下一条日志的位置。 */
    Index lastApplied() const noexcept { return lastApplied_; }

    /**
     * @brief 编码当前应用边界、键值和去重记录。
     * @return 带 CRC32 的快照字节。编码失败或超限时返回 Corruption。
     * @note 调用方负责保存字节以及关联的 Raft 快照任期。
     */
    StatusOr<std::string> serializeSnapshot() const;

    /**
     * @brief 完整校验快照后替换状态。已有应用进度时，要求快照更新。
     * @param bytes serializeSnapshot() 生成的完整字节序列。
     * @return 成功返回 Ok，旧快照返回 InvalidRequest，格式或内容错误返回 Corruption。
     * @post 成功后从快照索引的下一条日志继续应用。失败时保留原状态。
     */
    Status restoreSnapshot(std::string_view bytes);

private:
    struct ValueEntry {
        std::string value;
        Index revision;  ///< 最近一次成功写入该键的全局日志索引。
    };

    struct ClientRecord {
        proto::KvRequest request;  ///< 最新接受执行的请求及其逻辑参数。
        proto::KvResponse result;  ///< 首次执行的完整响应，包括当时返回的 revision。
    };

    /** @brief 执行已通过请求校验和去重检查的操作。 */
    proto::KvResponse execute(Index index, const proto::KvRequest& request);

    // Key order makes snapshot bytes independent of insertion history.
    std::map<std::string, ValueEntry> entries_;
    std::map<std::string, ClientRecord> clients_;  ///< 每个 client_id 只保留最新一条。
    std::size_t entryBytes_ = 0;  ///< 所有现存键名和值的字节数之和。
    Index lastApplied_ = 0;       ///< 已处理的最后一个索引，包括 Noop 和被业务拒绝的日志。
};

}  // namespace statekv
