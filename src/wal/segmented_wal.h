/**
 * @file segmented_wal.h
 * @brief 定义 M3 自研分段 WAL 的核心记录接口。
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "statekv/common/status.h"
#include "statekv/common/types.h"

namespace statekv {

/// 待写入的一条日志记录；payload 为上层编码后的不透明字节。
struct WalEntry {
    Term term = 0;
    std::uint16_t type = 0;
    std::string payload;
};

/// 从 WAL 读出的日志记录，带全局日志索引。
struct WalRecord {
    Index index = 0;
    Term term = 0;
    std::uint16_t type = 0;
    std::string payload;
};

/**
 * @brief MANIFEST 驱动的单写者分段 WAL。
 *
 * 每次正常 append 在返回前同步活跃段；write_at/compact 通过完整新代复制再原子发布清单，
 * 崩溃后只恢复完整旧代或新代。所有修改入口串行执行。
 */
class SegmentedWal {
public:
    struct Options {
        std::string directory;          ///< 节点私有 raft_wal 目录。
        std::string cluster_id;         ///< 写入 MANIFEST 并校验的集群标识。
        std::uint32_t node_id = 0;      ///< 写入 MANIFEST 并校验的节点标识。
        std::uint64_t segment_size = 64ULL * 1024ULL * 1024ULL;
        Index protected_index = 0;  ///< 已应用或已持久化配置覆盖的前缀不可截断。
        // 在扫描和任何尾部修复前，按 MANIFEST 中的实际边界选择前缀证明。
        std::function<bool(Index, Term)> verify_base;
        // 只在 open 扫描完整记录时调用，在任何尾部修复前检查受保护前缀。
        std::function<bool(Index, Term, std::uint16_t, const std::string&)> verify_record;
        std::function<void()> on_failure;  ///< 运行时 I/O 或完整性失败回调。
    };

    static StatusOr<std::unique_ptr<SegmentedWal>> open(Options options);
    ~SegmentedWal();
    SegmentedWal(const SegmentedWal&) = delete;
    SegmentedWal& operator=(const SegmentedWal&) = delete;

    /// 追加并同步一条日志；成功时返回分配的 index。
    Status append(const WalEntry& entry, Index* assigned_index = nullptr);

    static constexpr std::size_t kGroupEntries = 32;
    static constexpr std::size_t kGroupBytes = 256 * 1024;

    /**
     * @brief 同步追加 1–32 条记录，载荷合计最多 256 KiB。成功返回首索引。
     * 同段共享一次数据同步。跨段先同步再封口，失败或崩溃可能留下完整前缀，
     * 不提供整批原子性。调用者只能在成功后确认；大记录使用 append。
     */
    [[nodiscard]] StatusOr<Index> appendBatch(const std::vector<WalEntry>& batch);

    /// 覆盖 index 并截断其后缀；index 必须位于 [start_index, next_slot] 内。
    Status writeAt(Index index, const WalEntry& entry);

    /// 一次发布整个替换后缀，失败不暴露半批。
    Status replaceSuffix(Index index, const std::vector<WalEntry>& batch);

    /// 唯一快照工作线程预写单段保留后缀，不改变可见边界。仅 compact 可发布。
    Status prepareCompact(Index last_index);

    /// 清理到 last_index（含）；保留 > last_index 的记录。
    Status compact(Index last_index);

    /// 调用方须已校验快照、暂停应用并持久化安装意图。相同边界可重试。
    /// 本地任期匹配时保留后缀，否则由快照建立空日志代。
    Status installSnapshotBoundary(Index index, Term term);

    /// 确保活跃段已同步。
    Status flush();

    StatusOr<WalRecord> entryAt(Index index) const;
    /// include_base 为 false 时不返回已压缩边界的任期，与 NuRaft term_at 一致。
    StatusOr<Term> termAt(Index index, bool include_base = true) const;
    /// 读取 [start,end)。one_block 只读同段首块，最多 256 KiB，超大记录单独返回。
    StatusOr<std::vector<WalRecord>> entries(Index start, Index end,
                                              bool one_block = false) const;

    Index startIndex() const;
    Index nextIndex() const;
    std::size_t segmentCount() const;
    bool failed() const;

private:
    struct Impl;
    explicit SegmentedWal(std::unique_ptr<Impl> impl);
    std::unique_ptr<Impl> impl_;
};

}  // namespace statekv
