/**
 * @file types.h
 * @brief 定义 Raft 任期、全局日志索引及持久化元数据。
 */

#pragma once

#include <cstdint>

namespace statekv {

/// Raft 选举任期。0 是节点尚未进入选举时的初始值。
using Term = std::uint64_t;
/// 日志的全局位置。首条日志从 1 开始，快照压缩后仍使用全局位置。
using Index = std::uint64_t;
/// 固定成员的节点标识。0 为未设置的哨兵值。
using NodeId = std::uint32_t;

/// Raft 节点的当前角色，仅由 Raft 逻辑线程读写。
enum class Role {
    Follower,
    Candidate,
    Leader,
};

/// 共同标识快照与 Raft 日志的对齐边界。
struct SnapshotMeta {
    /** @brief 快照覆盖的最后一个全局日志索引，0 表示无快照。 */
    Index lastIncludedIndex = 0;
    Term lastIncludedTerm = 0;  ///< 边界日志的任期，用来判断本地日志后缀能否保留。
};

constexpr bool operator==(const SnapshotMeta& left, const SnapshotMeta& right) {
    return left.lastIncludedIndex == right.lastIncludedIndex &&
           left.lastIncludedTerm == right.lastIncludedTerm;
}

constexpr bool operator!=(const SnapshotMeta& left, const SnapshotMeta& right) {
    return !(left == right);
}

/// 需要持久化的选举状态，任期和投票共同约束重启后的投票行为。
struct HardState {
    Term currentTerm = 0;
    NodeId votedFor = 0;  ///< 0 表示当前任期尚未投票。
};

}  // namespace statekv
