/**
 * @file disk_log_store.h
 * @brief NuRaft 同步分段日志适配器。
 */

#pragma once

#include <cstdint>
#include <functional>
#include "wal/segmented_wal.h"
#include <mutex>
#include <vector>

#include <libnuraft/nuraft.hxx>
#ifdef STATEKV_BATCH_APPLY
#include <libnuraft/follower_batch.hxx>
#endif

namespace statekv {

class DiskLogStore final : public nuraft::log_store
#ifdef STATEKV_BATCH_APPLY
    , public nuraft::follower_batch
#endif
{
public:
    // 安装模式下 compact 只接受已校验的快照。持日志锁调用，不得重入日志存储。
    // 返回任期前必须同步持久化安装意图。返回 StaleRequest 表示尚未写意图且拒绝安装。
    using PrepareInstall = std::function<StatusOr<Term>(Index)>;
    // 常规回收与远端安装分别授权。准备回收时持日志锁，不允许回调重入。
    using PrepareCompaction = std::function<Status(const SegmentedWal&, Index)>;
    explicit DiskLogStore(std::unique_ptr<SegmentedWal> wal, std::function<void()> on_failure = {},
                          PrepareInstall prepare_install = {}, PrepareCompaction prepare_compaction = {},
                          bool follower_batch = false);
#ifdef STATEKV_BATCH_APPLY
    // 只统计 NuRaft 交给合批接口的请求，单条、回滚和重叠请求通常不经过这里。
    struct FollowerStats {
        std::uint64_t batches = 0, records = 0;
        std::size_t max_entries = 0;
        std::uint64_t over_count = 0, over_bytes = 0, invalid = 0, discontinuous = 0;
    };
    FollowerStats followerStats() const;
    /// 仅对整批新增的业务日志共享同步。false 表示未写入，可逐条处理。
    bool append_follower_batch(nuraft::ulong first,
        const std::vector<nuraft::ptr<nuraft::log_entry>>& entries) override;
#endif

    /// 后台核验已提交前缀，预写保留段。正式切换仍在 compact_async 内串行执行。
    const SegmentedWal& committedLog() const { return *wal_; }

    Status prepareCompact(Index through) { return wal_->prepareCompact(through); }

    nuraft::ulong next_slot() const override;
    nuraft::ulong start_index() const override;
    nuraft::ptr<nuraft::log_entry> last_entry() const override;
    nuraft::ulong append(nuraft::ptr<nuraft::log_entry>& entry) override;
    void write_at(nuraft::ulong index, nuraft::ptr<nuraft::log_entry>& entry) override;
    nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>> log_entries(
        nuraft::ulong start, nuraft::ulong end) override;
    nuraft::ptr<nuraft::log_entry> entry_at(nuraft::ulong index) override;
    nuraft::ulong term_at(nuraft::ulong index) override;
    nuraft::ptr<nuraft::buffer> pack(nuraft::ulong index, std::int32_t cnt) override;
    void apply_pack(nuraft::ulong index, nuraft::buffer& pack) override;
    bool compact(nuraft::ulong last_log_index) override;
    void compact_async(nuraft::ulong last,
                       const nuraft::async_result<bool>::handler_type& done) override;
    void end_of_append_batch(nuraft::ulong, nuraft::ulong) override;
    bool flush() override;

private:
    void require(bool valid) const;
    std::function<void()> on_failure_;
    PrepareInstall prepare_install_;
    PrepareCompaction prepare_compaction_;
    WalEntry encode(const nuraft::ptr<nuraft::log_entry>& entry) const;
    nuraft::ptr<nuraft::log_entry> read(Index index) const;
    const bool follower_batch_;
#ifdef STATEKV_BATCH_APPLY
    FollowerStats follower_stats_;
#endif
    mutable std::mutex mutex_;
    std::unique_ptr<SegmentedWal> wal_;
};

}  // namespace statekv
