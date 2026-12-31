/**
 * @file disk_log_store.cpp
 * @brief 实现 同步分段日志存储与批量打包格式。
 */

#include "../common/write_trace.h"
#include "disk_log_store.h"
#include "group_proposal.h"

#include <algorithm>
#include <cstddef>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <cstdint>
#include <vector>
#include <limits>
#include <stdexcept>
#include <utility>

namespace statekv {
namespace {
constexpr std::size_t kMaxPackBytes = 128U * 1024 * 1024;
constexpr std::size_t kMaxEntryBytes = 1024U * 1024;
constexpr std::int32_t kMaxEntries = 1000;
constexpr auto kLast = std::numeric_limits<nuraft::ulong>::max();

constexpr std::size_t kHeader = sizeof(nuraft::ulong) + sizeof(nuraft::byte);
}  // namespace

// NuRaft 的 write_at/apply_pack 无错误返回值。异常中断调用，禁止继续确认。
void DiskLogStore::require(bool valid) const {
    if (!valid) {
        if (on_failure_) {
            on_failure_();
        }
        throw std::runtime_error("invalid NuRaft disk log range or pack");
    }
}
DiskLogStore::DiskLogStore(std::unique_ptr<SegmentedWal> wal, std::function<void()> on_failure,
                           PrepareInstall prepare_install, PrepareCompaction prepare_compaction,
                           bool follower_batch)
    : on_failure_(std::move(on_failure)), prepare_install_(std::move(prepare_install)),
      prepare_compaction_(std::move(prepare_compaction)),
      follower_batch_(follower_batch), wal_(std::move(wal)) {
    require(wal_ != nullptr);
}

WalEntry DiskLogStore::encode(const nuraft::ptr<nuraft::log_entry>& entry) const {
    require(entry && !entry->is_buf_null() &&
            (entry->get_val_type() == nuraft::app_log || entry->get_val_type() == nuraft::conf));
    const auto& buf = entry->get_buf();
    require(buf.size() <= kMaxEntryBytes - kHeader);
    return {entry->get_term(), static_cast<std::uint16_t>(entry->get_val_type()),
            std::string(reinterpret_cast<const char*>(buf.data_begin()), buf.size())};
}

nuraft::ptr<nuraft::log_entry> DiskLogStore::read(Index index) const {
    if (!index) return nuraft::cs_new<nuraft::log_entry>(0, nuraft::buffer::alloc(sizeof(Index)));
    auto result = wal_->entryAt(index);
    require(result.status() == Status::Ok);
    const auto& record = result.value();
    require(record.payload.size() <= kMaxEntryBytes - kHeader &&
            (record.type == nuraft::app_log || record.type == nuraft::conf));
    auto buf = nuraft::buffer::alloc(record.payload.size());
    std::memcpy(buf->data_begin(), record.payload.data(), record.payload.size());
    return nuraft::cs_new<nuraft::log_entry>(record.term, buf,
        static_cast<nuraft::log_val_type>(record.type));
}

nuraft::ulong DiskLogStore::next_slot() const { return wal_->nextIndex(); }
nuraft::ulong DiskLogStore::start_index() const { return wal_->startIndex(); }

nuraft::ptr<nuraft::log_entry> DiskLogStore::last_entry() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return read(next_slot() == start_index() ? 0 : next_slot() - 1);
}

nuraft::ulong DiskLogStore::append(nuraft::ptr<nuraft::log_entry>& entry) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (auto* group = activeGroup) {
        // 仅给这一批的 pre_commit 预留位置。next_slot 和复制读取只看已同步 WAL。
        const auto offset = group->entries.size();
        if (!offset) group->first = next_slot();
        require(!group->durable && offset < group->logs.size() &&
                group->logs.size() <= SegmentedWal::kGroupEntries &&
                group->logs.size() <= kLast - group->first && next_slot() == group->first &&
                entry && entry->get_val_type() == nuraft::app_log &&
                entry->get_term() == group->term && entry->get_buf_ptr() == group->logs[offset]);
        group->entries.push_back(encode(entry));
        return group->first + offset;
    }
    Index index = 0;
#ifdef STATEKV_WRITE_TRACE
    trace::append(next_slot());
#endif
    require(next_slot() < kLast && wal_->append(encode(entry), &index) == Status::Ok);
    trace::mark('D', index);
    return index;
}

#ifdef STATEKV_BATCH_APPLY
DiskLogStore::FollowerStats DiskLogStore::followerStats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return follower_stats_;
}

bool DiskLogStore::append_follower_batch(nuraft::ulong first,
        const std::vector<nuraft::ptr<nuraft::log_entry>>& entries) {
    if (!follower_batch_ || entries.size() < 2) return false;
    std::lock_guard<std::mutex> lock(mutex_);
    auto& stats = follower_stats_;
    stats.max_entries = std::max(stats.max_entries, entries.size());
    if (entries.size() > SegmentedWal::kGroupEntries) {
        ++stats.over_count;
        return false;
    }
    if (first != next_slot() || entries.size() > kLast - first) {
        ++stats.discontinuous;
        return false;
    }
    std::size_t remaining = SegmentedWal::kGroupBytes;
    for (const auto& entry : entries) {
        if (!entry || !entry->get_term() || entry->get_val_type() != nuraft::app_log ||
            entry->is_buf_null()) {
            ++stats.invalid;
            return false;
        }
        if (entry->get_buf().size() > remaining) {
            ++stats.over_bytes;
            return false;
        }
        remaining -= entry->get_buf().size();
    }
    std::vector<WalEntry> batch;
    batch.reserve(entries.size());
    for (const auto& entry : entries) batch.push_back(encode(entry));

    // 进入 WAL 后可能已有部分段落盘，失败必须停服，不能回退重写。
    const auto written = wal_->appendBatch(batch);
    require(written.status() == Status::Ok && written.value() == first);
    ++stats.batches;
    stats.records += entries.size();
#ifdef STATEKV_TEST_SMALL_SEGMENTS
    std::fprintf(stderr, "follower_batch first=%llu count=%zu\n",
                 static_cast<unsigned long long>(first), batch.size());
#endif
    return true;
}
#endif

void DiskLogStore::write_at(nuraft::ulong index, nuraft::ptr<nuraft::log_entry>& entry) {
    std::lock_guard<std::mutex> lock(mutex_);
    require(wal_->writeAt(index, encode(entry)) == Status::Ok);
}

nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>> DiskLogStore::log_entries(
    nuraft::ulong start, nuraft::ulong end) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (start < start_index() || end > next_slot() || start > end) return nullptr;
    auto result = nuraft::cs_new<std::vector<nuraft::ptr<nuraft::log_entry>>>();
    trace::mark('R', start, end - start);
    for (auto i = start; i < end; ++i) result->push_back(read(i));
    trace::mark('S', start, end - start);
    return result;
}

nuraft::ptr<nuraft::log_entry> DiskLogStore::entry_at(nuraft::ulong index) {
#ifdef STATEKV_WRITE_TRACE
    const auto start = trace::nowNs();
#endif
    std::lock_guard<std::mutex> lock(mutex_);
#ifdef STATEKV_WRITE_TRACE
    const auto locked = trace::nowNs();
#endif
    if (index && (index < start_index() || index >= next_slot())) return nullptr;
    auto entry = read(index);
#ifdef STATEKV_WRITE_TRACE
    trace::last_read = {index, start, locked, trace::nowNs()};
#endif
    return entry;
}

nuraft::ulong DiskLogStore::term_at(nuraft::ulong index) {
    auto term = wal_->termAt(index, false);
    if (term.status() == Status::NotFound) return 0;
    require(term.status() == Status::Ok);
    return term.value();
}

nuraft::ptr<nuraft::buffer> DiskLogStore::pack(nuraft::ulong index,
                                                 std::int32_t cnt) {
    require(cnt > 0 && cnt <= kMaxEntries);
    std::vector<nuraft::ptr<nuraft::buffer>> serialized;
    std::size_t total_size =
        sizeof(std::int32_t) + static_cast<std::size_t>(cnt) * sizeof(std::int32_t);
    {
        std::lock_guard<std::mutex> lock(mutex_);
        require(index >= start_index() && index < next_slot() &&
                static_cast<nuraft::ulong>(cnt) <= next_slot() - index);
        serialized.reserve(static_cast<std::size_t>(cnt));
        for (std::int32_t offset = 0; offset < cnt; ++offset) {
            auto entry = read(index + static_cast<nuraft::ulong>(offset));
            auto bytes = entry->serialize();
            require(bytes != nullptr);
            require(bytes->size() <= kMaxEntryBytes && bytes->size() <= kMaxPackBytes - total_size);
            total_size += bytes->size();
            serialized.push_back(bytes);
        }
    }

    auto output = nuraft::buffer::alloc(total_size);
    require(output != nullptr);
    output->pos(0);
    output->put(static_cast<std::int32_t>(cnt));
    for (auto& bytes : serialized) {
        output->put(static_cast<std::int32_t>(bytes->size()));
        output->put(*bytes);
    }
    output->pos(0);
    return output;
}

void DiskLogStore::apply_pack(nuraft::ulong index, nuraft::buffer& pack) {
    require(pack.size() >= sizeof(std::int32_t) && pack.size() <= kMaxPackBytes);
    pack.pos(0);
    const auto count = pack.get_int();
    require(count > 0 && count <= kMaxEntries &&
            static_cast<std::size_t>(count) <=
                (pack.size() - pack.pos()) / (sizeof(std::int32_t) + kHeader));
    require(index <= kLast - static_cast<nuraft::ulong>(count));

    std::vector<WalEntry> parsed;
    parsed.reserve(static_cast<std::size_t>(count));
    for (std::int32_t offset = 0; offset < count; ++offset) {
        require(pack.size() - pack.pos() >= sizeof(std::int32_t));
        const auto length = pack.get_int();
        require(length >= static_cast<std::int32_t>(kHeader) &&
                static_cast<std::size_t>(length) <= kMaxEntryBytes &&
                static_cast<std::size_t>(length) <= pack.size() - pack.pos());
        auto local = nuraft::buffer::alloc(static_cast<std::size_t>(length));
        require(local != nullptr);
        pack.get(local);
        auto entry = nuraft::log_entry::deserialize(*local);
        require(entry && (entry->get_val_type() == nuraft::app_log ||
                          entry->get_val_type() == nuraft::conf));
        parsed.push_back(encode(entry));
    }
    require(pack.pos() == pack.size());

    std::lock_guard<std::mutex> lock(mutex_);
    require(index >= start_index() && index <= next_slot());
    require(wal_->replaceSuffix(index, parsed) == Status::Ok);
}

bool DiskLogStore::compact(nuraft::ulong last) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (prepare_install_) {
        if (!last || last >= kLast - 1 || last < start_index() - 1) return false;
        const auto term = prepare_install_(last);
        if (term.status() == Status::StaleRequest) return false;
        require(term.status() == Status::Ok);
        require(wal_->installSnapshotBoundary(last, term.value()) == Status::Ok);
        return true;
    }
    if (last >= next_slot()) return false;
    require(wal_->compact(last) == Status::Ok);
    return true;
}

void DiskLogStore::compact_async(nuraft::ulong last,
                                 const nuraft::async_result<bool>::handler_type& done) {
    bool success = false;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (prepare_compaction_ && last && last < next_slot()) {
            if (last >= start_index()) {
                const auto start = std::chrono::steady_clock::now();
                const auto status = prepare_compaction_(*wal_, last);
                if (status != Status::StaleRequest) {
                    const auto prepared = std::chrono::steady_clock::now();
                    require(status == Status::Ok && wal_->compact(last) == Status::Ok);
                    const auto done_at = std::chrono::steady_clock::now();
                    using Micros = std::chrono::microseconds;
                    std::fprintf(stderr, "raft_compact through=%llu prepare_us=%lld rewrite_us=%lld\n",
                        static_cast<unsigned long long>(last),
                        static_cast<long long>(std::chrono::duration_cast<Micros>(prepared - start).count()),
                        static_cast<long long>(std::chrono::duration_cast<Micros>(done_at - prepared).count()));
                    success = true;
                }
            } else {
                success = true;
            }
        }
    }
    nuraft::ptr<std::exception> error;
    done(success, error);
}

bool DiskLogStore::flush() {
    require(wal_->flush() == Status::Ok);
    return true;
}

void DiskLogStore::end_of_append_batch(nuraft::ulong first,
                                       nuraft::ulong count) {
    if (auto* group = activeGroup) {
        std::lock_guard<std::mutex> lock(mutex_);
        require(!group->durable && first == group->first && first == next_slot() &&
                count == group->logs.size() && count == group->entries.size());
        const auto written = wal_->appendBatch(group->entries);
        require(written.status() == Status::Ok && written.value() == first);
        group->durable = true;
        return;
    }
    // append 已逐条同步。批次结束时再次确认底层仍可同步。
    trace::mark('B', first);
    flush();
    trace::mark('L', first);
}

}  // namespace statekv
