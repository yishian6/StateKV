/**
 * @file storage.h
 * @brief 定义 Raft 对持久化批次、快照和恢复的抽象契约。
 */

#pragma once

#include <cstddef>
#include <string>
#include <vector>

#include "raft.pb.h"
#include "statekv/common/status.h"
#include "statekv/common/types.h"

namespace statekv {

/// 状态机快照的完整字节，以及与 Raft 日志对齐的索引和任期。
struct Snapshot {
    SnapshotMeta meta;
    std::string data;
};

/// 一次恢复看到的相容视图。日志仅包含快照边界之后的条目。
struct RecoveryState {
    HardState hardState;
    Snapshot snapshot;
    std::vector<proto::LogEntry> entries;  ///< 必须从 snapshot.meta.lastIncludedIndex 的下一位置开始。
};

/// 存储层流式接收快照分块的结果。
struct SnapshotStageResult {
    bool accepted = false;
    bool complete = false;
    std::size_t nextOffset = 0;
    /// 仅 complete=true 时有效；完整快照字节（存储层已完成 CRC 校验）。
    std::string data;
};

/**
 * @brief Raft 逻辑线程调用的同步持久化接口。
 * @details 写操作返回 Ok 时才能对外承诺已经持久化。失败可能伴随部分 I/O，
 * 调用方应停止使用该实例参与共识，直至恢复出完整的持久化状态。
 */
class Storage {
public:
    virtual ~Storage() = default;

    /**
     * @brief 持久化任期和投票，防止重启后同一任期重复投票。
     * @param hardState 要保留的最新任期和投票。
     * @return Ok 表示此状态已持久化。
     */
    [[nodiscard]] virtual Status saveHardState(const HardState& hardState) = 0;

    /**
     * @brief 将后缀截断和追加作为一个可恢复的批次。
     * @param truncateFrom 首个待移除的全局索引。0 表示只追加。
     * @param entries 按索引排列的新增条目。空时可用于只截断。
     * @return Ok 表示成功恢复时可看到完整批次。
     */
    [[nodiscard]] virtual Status appendBatch(Index truncateFrom,
                                             const std::vector<proto::LogEntry>& entries) = 0;

    /**
     * @brief 原子发布快照、保留后缀以及存储中最新的 HardState。
     * @param snapshot 已应用状态的完整快照及其日志边界。
     * @param retained 快照边界之后应保留的完整日志后缀，可为空。
     * @return Ok 表示恢复时会同时看到新的快照与对应后缀。
     */
    [[nodiscard]] virtual Status saveSnapshot(const Snapshot& snapshot,
                                              const std::vector<proto::LogEntry>& retained) = 0;

    /// 返回同一持久化视图。调用方从快照索引恢复初始应用及提交边界。
    [[nodiscard]] virtual StatusOr<RecoveryState> recover() = 0;

    /**
     * @brief 是否支持把 InstallSnapshot 分块直接落到受限临时文件。
     * @details 默认 false，RaftCore 会退回内存聚合；真实存储应覆盖为 true。
     */
    virtual bool supportsSnapshotStaging() const { return false; }

    /**
     * @brief 接收一个快照分块。
     * @param result accepted/nextOffset/complete/data；complete 时 data 为完整快照。
     * @return 仅 I/O 失败返回非 Ok；协议偏移/CRC 问题通过 accepted=false 表达。
     * @note 实现必须限制 total_size，且只接受相邻 offset；调用方仍负责 term/leader 校验。
     */
    virtual Status stageSnapshotChunk(const proto::InstallSnapshotRequest&,
                                     SnapshotStageResult*) {
        return Status::Unavailable;
    }
};

}  // namespace statekv
