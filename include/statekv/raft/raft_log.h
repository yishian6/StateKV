/**
 * @file raft_log.h
 * @brief 以全局日志索引访问快照边界和内存日志后缀。
 */

#pragma once

#include <cstddef>
#include <optional>
#include <vector>

#include "raft.pb.h"
#include "statekv/common/status.h"
#include "statekv/common/types.h"

namespace statekv {

/**
 * @brief 由 Raft 逻辑线程独占的内存日志。
 * @details 快照边界保留索引与任期，快照之后的连续日志才占用后缀数组。
 * RaftCore 负责决定提交边界并协调 Storage 的持久化顺序。
 */
class RaftLog {
public:
    /**
     * @brief 用持久化快照元数据和连续后缀构造日志。
     * @param snapshot 已恢复的日志基点，空快照用索引 0 和任期 0 表示。
     * @param suffix 从快照索引的下一位置开始的有序日志。
     * @return 边界不合法、索引不连续或任期倒退时返回 Corruption。
     */
    static StatusOr<RaftLog> recover(SnapshotMeta snapshot, std::vector<proto::LogEntry> suffix);

    /// 快照索引和任期用于同 Leader 校验被压缩的前驱。
    SnapshotMeta snapshotMeta() const noexcept { return snapshot_; }

    /// 末尾索引。后缀为空时等于快照索引。
    Index lastIndex() const noexcept;

    /// 返回条目任期。压缩边界仍可查询，已丢弃和不存在的位置返回空。
    std::optional<Term> termAt(Index index) const noexcept;

    /**
     * @brief 从全局索引 from 开始返回连续的日志副本。
     * @param from 首条待复制的日志索引。
     * @param maxBytes 条目的 Protobuf 编码大小之和上限，不含外层 RPC 编码。
     * @return 起点已压缩时返回 NotFound，起点跳过日志末尾时返回 InvalidRequest。
     * 从末尾下一位置开始或预算放不下首条时，返回空批次。
     */
    StatusOr<std::vector<proto::LogEntry>> slice(Index from, std::size_t maxBytes) const;

    /**
     * @brief 读取单条日志，用于按提交边界有序 apply。
     * @return 已压缩或越过末尾时返回 NotFound，其余情况返回条目副本。
     */
    StatusOr<proto::LogEntry> entryAt(Index index) const;

    /**
     * @brief 从 first 起替换未提交后缀。first 是末尾下一位置时表示追加。
     * @param first 首个受影响的索引，必须在已提交边界之后。
     * @param suffix 新后缀，索引必须紧接保留前缀。空后缀表示只截断。
     * @param committed 调用方已知的提交索引，必须介于快照与日志末尾之间。
     * @return 非法范围或条目返回 InvalidRequest，原日志保持完整。
     * @note 调用方仅在持久化成功后发布新的内存日志。心跳无需调用此接口。
     */
    Status truncateAndAppend(Index first, std::vector<proto::LogEntry> suffix, Index committed);

    /**
     * @brief 压缩至 through，保留该位置任期和之后的日志。
     * @param through 快照覆盖的最后一个日志索引。
     * @param committed 调用方已知的提交索引。through 不可越过它。
     * @return 超出范围时返回 InvalidRequest。重复压缩同一边界成功。
     * @note 调用方须先确认该索引已应用并生成对应快照。
     */
    Status compact(Index through, Index committed);

private:
    SnapshotMeta snapshot_;
    std::vector<proto::LogEntry> entries_;  ///< 首条对应 snapshot_.lastIncludedIndex + 1。
};

}  // namespace statekv
