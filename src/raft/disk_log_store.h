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

namespace statekv {

class DiskLogStore final : public nuraft::log_store {
public:
    explicit DiskLogStore(std::unique_ptr<SegmentedWal> wal, std::function<void()> on_failure = {});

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
    void end_of_append_batch(nuraft::ulong, nuraft::ulong) override;
    bool flush() override;

private:
    void require(bool valid) const;
    std::function<void()> on_failure_;
    WalEntry encode(const nuraft::ptr<nuraft::log_entry>& entry) const;
    nuraft::ptr<nuraft::log_entry> read(Index index) const;
    mutable std::mutex mutex_;
    std::unique_ptr<SegmentedWal> wal_;
};

}  // namespace statekv
