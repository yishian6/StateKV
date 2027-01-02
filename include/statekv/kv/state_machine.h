/**
 * @file state_machine.h
 * @brief 定义 V4 业务状态机：按已提交日志顺序应用命令，
 * 并在同一批次中持久化业务数据、写去重记录与应用进度。
 */

#pragma once

#include <array>
#include <cstddef>
#include <string_view>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "statekv/common/status.h"
#include "statekv/common/types.h"

namespace rocksdb {
class DB;
class WriteBatch;
}

namespace statekv {

inline constexpr std::uint32_t kCommandFormatVersion = 1;
inline constexpr std::size_t kMaxKeyBytes = 256;
inline constexpr std::size_t kMaxValueBytes = 64U * 1024U;
inline constexpr std::size_t kMaxClientIdBytes = 128;

/// 单个键的业务值与最近一次成功修改的日志索引。
struct ValueEntry {
    std::string value;
    std::uint64_t revision = 0;
};

/// 一次 apply 的可预期业务结果；格式或索引等内部错误通过 StatusOr 返回。
struct ApplyResult {
    Status status = Status::Ok;
    std::string value;
    std::uint64_t revision = 0;
    std::uint32_t leader_hint = 0;
};

/**
 * @brief 单所有者 KV 状态机。
 *
 * 必须由同一个逻辑线程顺序调用 apply；内部不添加业务互斥锁。
 * apply 成功返回后，业务数据、去重记录和 applied_index 都已同步写入 RocksDB。
 */
class KVStateMachine {
public:
    using Prefix = std::array<unsigned char, 32>;
    // 启动扫描与正常提交共用相同的定长头、类型标记和原始载荷。
    static bool extendPrefix(Prefix& prefix, Index index, Term term,
                             bool configuration, std::string_view payload);
    const Prefix& appliedPrefix() const noexcept { return prefix_; }

    struct Options {
        std::string db_path;                     ///< 节点独立的 state_db 目录。
        std::string cluster_id;
        std::uint32_t node_id = 0;
        bool require_existing = false;
        std::size_t max_clients = 1024;          ///< 允许注册的 client 数量上限。
        /**
         * @brief 批次写入前的测试注入点。
         *
         * 返回非 Ok 时本次 apply 以该状态失败，不修改数据库、去重计数和应用进度。
         * 生产路径保持为空。
         */
        std::function<Status()> before_batch_write;
        std::size_t batch_byte_limit = 0;  ///< 测试批次构造失败，0 使用 RocksDB 默认无限制。
    };

    /**
     * @brief 打开或创建状态数据库，校验格式并恢复应用进度与 client 计数。
     * @return 失败时返回 Corruption（元数据缺失、格式损坏）或 Unavailable（无法打开数据库）。
     */
    static StatusOr<std::unique_ptr<KVStateMachine>> open(Options options);

    ~KVStateMachine();
    KVStateMachine(const KVStateMachine&) = delete;
    KVStateMachine& operator=(const KVStateMachine&) = delete;

    /**
     * @brief 应用一条已提交命令。
     * @param index 必须等于当前 applied_index + 1。
     * @param command 序列化的 statekv.v4.Command。
     * @return 业务结果；索引不连续、命令无法解析或字段不合法时返回 Corruption，
     *         且不推进应用进度。重复请求、CAS 冲突等业务结果通过 ApplyResult 返回。
     * @note client 的连续序号规则：新 client 必须从 1 开始；跳号、旧号或同号不同摘要
     *       只返回业务失败，不更新去重记录。达到 max_clients 时新 client 返回 Busy。
     */
    StatusOr<ApplyResult> apply(Index index, const std::string& command, Term term = 0);

    /** @brief 由上层确认已提交的连续业务日志，不能跨越配置项。 */
    struct Committed {
        Index index;
        Term term;
        std::string bytes;
    };
    static constexpr std::size_t kMaxApplyBatch = 32;

    /**
     * @brief 单所有者按序应用 1 至 32 条日志，批内读可见前序变更。
     * @return 同步原子写成功后按输入顺序返回结果。内部失败不发布结果，
     *         调用者必须停止应用并在恢复时重新核验进度。
     */
    StatusOr<std::vector<ApplyResult>> applyBatch(const std::vector<Committed>& entries);

    static constexpr std::size_t kMaxReadBatch = 32;
    struct AppliedRead {
        Index applied_index;
        std::vector<ApplyResult> results;
    };

    /**
     * @brief 在一个已应用的边界按入参顺序读取一批键。
     * @param minimum_index 调用方通过共识确定的非零安全索引。
     * @param keys 1 至 32 个业务键，允许重复。
     * @return 本地进度不足时返回 Busy，缺失键在批内返回 NotFound。
     *         参数非法或存储读取失败时整批返回错误。
     * @note 仅由状态机所有者调用，与 apply 和快照安装串行。返回值持有数据副本。
     *       此接口只校验本地进度，上层负责证明读取资格。
     */
    StatusOr<AppliedRead> readApplied(Index minimum_index,
                                     const std::vector<std::string_view>& keys) const;

    /**
     * @brief 为没有业务载荷的已提交日志（如 Raft 配置项）推进应用进度。
     * @param index 必须等于当前 applied_index + 1。
     * @note 仅同步写入元数据，不修改业务数据、去重记录和 client 计数。
     */
    Status advanceAppliedIndex(Index index, Term term = 0, std::string_view config = {});

    /**
     * @brief 在非零且等于当前已应用索引的边界生成并校验本地副本。
     * @param path 调用方独占的全新绝对路径，父目录须已存在。
     * @param verification_us 可选输出，记录只读校验耗时（微秒）。
     * @note 由状态机所有者与 apply、advanceAppliedIndex 串行调用。该操作同步刷盘，
     *       不发布快照、不推进进度。失败后不得使用残留目录。
     * @return InvalidRequest 表示参数非法，Conflict 表示进度不符，
     *         Unavailable 表示存储操作失败，Corruption 表示副本校验失败。
     */
    Status createCheckpoint(Index expected, const std::string& path,
                            std::int64_t* verification_us = nullptr);

    /// 固定检查点及其校验信息。仅所有者可调用，返回的副本必须 verify 成功后才能发布。
    struct CheckpointView {
        Index index;
        Prefix prefix;
        std::string identity;
        std::uint64_t clients;
        /// 不访问活动库，允许在后台核验捕获的副本或更早的历史代。
        Status verify(const std::string& path, Index expected, const Prefix& digest) const;
    };
    StatusOr<CheckpointView> captureCheckpoint(Index expected, const std::string& path);

    /// 在独立接收目录只读核验来源身份，不访问运行中的状态机。
    static Status verifyIncomingCheckpoint(const Options& source, Index expected,
                                           const Prefix& prefix);
    /// 仅处理已隔离的接收副本，重绑后为接收节点生成不可变 Checkpoint。
    static Status rebindIncoming(Options source, NodeId receiver, Index expected,
                                 const Prefix& prefix, const std::string& checkpoint);
    /// 只读检查本节点历史副本的身份、进度、前缀和 SST 完整性。
    Status verifyCheckpoint(const std::string& path, Index expected, const Prefix& prefix) const;

    /// 仅在 NuRaft 暂停应用后切换到已重绑的工作库。保留本节点的执行选项。
    Status activateCheckpoint(Options options, Index expected, const Prefix& prefix);

    /// 最近一次成功批次写入后的 applied_index。
    Index appliedIndex() const noexcept { return applied_index_; }

private:
    KVStateMachine(std::unique_ptr<rocksdb::DB> db, Options options);

    /// 单次同步写入业务变更、去重和最终进度，成功后才发布内存状态。
    Status persist(rocksdb::WriteBatch& batch, Index index, const Prefix& prefix,
                   std::uint64_t clients, bool trace_write = true);

    std::unique_ptr<rocksdb::DB> db_;
    std::size_t max_clients_;
    std::function<Status()> before_batch_write_;
    std::size_t batch_byte_limit_;
    Prefix prefix_{};
    std::string identity_;
    Index applied_index_ = 0;
    std::uint64_t client_count_ = 0;
};

}  // namespace statekv
