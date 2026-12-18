/**
 * @file memory_log_store.h
 * @brief M2 临时使用的线程安全内存日志存储，不承载崩溃恢复。
 */

#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <vector>

#include <libnuraft/nuraft.hxx>

namespace statekv {

class MemoryLogStore final : public nuraft::log_store {
public:
    explicit MemoryLogStore(std::function<void()> on_failure = {});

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
    bool flush() override;

private:
    void require(bool valid) const;
    std::function<void()> on_failure_;
    nuraft::ptr<nuraft::log_entry> clone(
        const nuraft::ptr<nuraft::log_entry>& entry) const;

    mutable std::mutex mutex_;
    std::map<nuraft::ulong, nuraft::ptr<nuraft::log_entry>> entries_;
    nuraft::ulong start_index_ = 1;
    nuraft::ulong next_index_ = 1;
    nuraft::ptr<nuraft::log_entry> dummy_;
};

}  // namespace statekv
