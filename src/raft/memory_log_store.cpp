/**
 * @file memory_log_store.cpp
 * @brief 实现 M2 三节点实验所需的内存日志存储与批量打包格式。
 */

#include "memory_log_store.h"

#include <cstddef>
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
void MemoryLogStore::require(bool valid) const {
    if (!valid) {
        if (on_failure_) {
            on_failure_();
        }
        throw std::runtime_error("invalid NuRaft memory log range or pack");
    }
}
MemoryLogStore::MemoryLogStore(std::function<void()> on_failure)
    : on_failure_(std::move(on_failure)) {
    auto buffer = nuraft::buffer::alloc(sizeof(nuraft::ulong));
    dummy_ = nuraft::cs_new<nuraft::log_entry>(0, buffer);
}

nuraft::ptr<nuraft::log_entry> MemoryLogStore::clone(
    const nuraft::ptr<nuraft::log_entry>& entry) const {
    require(entry && !entry->is_buf_null() &&
            entry->get_buf().size() <= kMaxEntryBytes - kHeader);
    return nuraft::cs_new<nuraft::log_entry>(
        entry->get_term(), nuraft::buffer::clone(entry->get_buf()), entry->get_val_type(),
        entry->get_timestamp(), entry->has_crc32(), entry->get_crc32(), false);
}

nuraft::ulong MemoryLogStore::next_slot() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return next_index_;
}

nuraft::ulong MemoryLogStore::start_index() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return start_index_;
}

nuraft::ptr<nuraft::log_entry> MemoryLogStore::last_entry() const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (next_index_ == start_index_) {
        return clone(dummy_);
    }
    const auto found = entries_.find(next_index_ - 1);
    if (found == entries_.end()) {
        return clone(dummy_);
    }
    return clone(found->second);
}

nuraft::ulong MemoryLogStore::append(nuraft::ptr<nuraft::log_entry>& entry) {
    std::lock_guard<std::mutex> lock(mutex_);
    require(entry && next_index_ < kLast);
    const auto index = next_index_;
    entries_[index] = clone(entry);
    ++next_index_;
    return index;
}

void MemoryLogStore::write_at(nuraft::ulong index,
                              nuraft::ptr<nuraft::log_entry>& entry) {
    std::lock_guard<std::mutex> lock(mutex_);
    require(entry && index >= start_index_ && index <= next_index_ && index < kLast);
    auto copy = clone(entry);
    entries_.erase(entries_.lower_bound(index), entries_.end());
    entries_[index] = std::move(copy);
    next_index_ = index + 1;
}

nuraft::ptr<std::vector<nuraft::ptr<nuraft::log_entry>>> MemoryLogStore::log_entries(
    nuraft::ulong start, nuraft::ulong end) {
    auto result = nuraft::cs_new<std::vector<nuraft::ptr<nuraft::log_entry>>>();
    std::lock_guard<std::mutex> lock(mutex_);
    if (start < start_index_ || end > next_index_ || start > end) {
        return nullptr;
    }
    result->reserve(static_cast<std::size_t>(end - start));
    for (auto index = start; index < end; ++index) {
        const auto found = entries_.find(index);
        if (found == entries_.end()) {
            return nullptr;
        }
        result->push_back(clone(found->second));
    }
    return result;
}

nuraft::ptr<nuraft::log_entry> MemoryLogStore::entry_at(nuraft::ulong index) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (index == 0) {
        return clone(dummy_);
    }
    const auto found = entries_.find(index);
    return found == entries_.end() ? nullptr : clone(found->second);
}

nuraft::ulong MemoryLogStore::term_at(nuraft::ulong index) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (index == 0 || index < start_index_) {
        return 0;
    }
    const auto found = entries_.find(index);
    return found == entries_.end() ? 0 : found->second->get_term();
}

nuraft::ptr<nuraft::buffer> MemoryLogStore::pack(nuraft::ulong index,
                                                 std::int32_t cnt) {
    require(cnt > 0 && cnt <= kMaxEntries);
    std::vector<nuraft::ptr<nuraft::buffer>> serialized;
    std::size_t total_size =
        sizeof(std::int32_t) + static_cast<std::size_t>(cnt) * sizeof(std::int32_t);
    {
        std::lock_guard<std::mutex> lock(mutex_);
        require(index >= start_index_ && index < next_index_ &&
                static_cast<nuraft::ulong>(cnt) <= next_index_ - index);
        serialized.reserve(static_cast<std::size_t>(cnt));
        for (std::int32_t offset = 0; offset < cnt; ++offset) {
            const auto found = entries_.find(index + static_cast<nuraft::ulong>(offset));
            require(found != entries_.end());
            auto entry = clone(found->second);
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

void MemoryLogStore::apply_pack(nuraft::ulong index, nuraft::buffer& pack) {
    require(pack.size() >= sizeof(std::int32_t) && pack.size() <= kMaxPackBytes);
    pack.pos(0);
    const auto count = pack.get_int();
    require(count > 0 && count <= kMaxEntries &&
            static_cast<std::size_t>(count) <=
                (pack.size() - pack.pos()) / (sizeof(std::int32_t) + kHeader));
    require(index <= kLast - static_cast<nuraft::ulong>(count));

    std::vector<nuraft::ptr<nuraft::log_entry>> parsed;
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
        parsed.push_back(std::move(entry));
    }
    require(pack.pos() == pack.size());

    std::lock_guard<std::mutex> lock(mutex_);
    require(index >= start_index_ && index <= next_index_);
    entries_.erase(entries_.lower_bound(index), entries_.end());
    for (std::int32_t offset = 0; offset < count; ++offset) {
        entries_[index + static_cast<nuraft::ulong>(offset)] =
            parsed[static_cast<std::size_t>(offset)];
    }
    next_index_ = index + static_cast<nuraft::ulong>(count);
}

bool MemoryLogStore::compact(nuraft::ulong last_log_index) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (last_log_index >= next_index_) {
        return false;
    }
    entries_.erase(entries_.upper_bound(0), entries_.upper_bound(last_log_index));
    if (last_log_index + 1 > start_index_) {
        start_index_ = last_log_index + 1;
    }
    return true;
}

bool MemoryLogStore::flush() { return true; }

}  // namespace statekv
