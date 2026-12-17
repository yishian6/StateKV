/**
 * @file raft_log.cpp
 * @brief 实现日志后缀的全局索引映射及提交前缀保护。
 */

#include "statekv/raft/raft_log.h"

#include <iterator>
#include <limits>
#include <utility>

namespace statekv {

StatusOr<RaftLog> RaftLog::recover(SnapshotMeta snapshot, std::vector<proto::LogEntry> suffix) {
    // 只有初始虚拟边界允许任期为 0，有快照时索引和任期都必须有效。
    if ((snapshot.lastIncludedIndex == 0) != (snapshot.lastIncludedTerm == 0)) {
        return StatusOr<RaftLog>(Status::Corruption);
    }

    RaftLog log;
    log.snapshot_ = snapshot;
    if (!suffix.empty()) {
        const Index base = snapshot.lastIncludedIndex;
        if (base == std::numeric_limits<Index>::max() ||
            log.truncateAndAppend(base + 1, std::move(suffix), base) != Status::Ok) {
            return StatusOr<RaftLog>(Status::Corruption);
        }
    }
    return StatusOr<RaftLog>(std::move(log));
}

Index RaftLog::lastIndex() const noexcept {
    return entries_.empty() ? snapshot_.lastIncludedIndex : entries_.back().index();
}

std::optional<Term> RaftLog::termAt(Index index) const noexcept {
    const Index base = snapshot_.lastIncludedIndex;
    if (index == base) {
        return snapshot_.lastIncludedTerm;
    }
    if (index < base || index > lastIndex()) {
        return std::nullopt;
    }
    // 全局索引先减掉快照边界和虚拟前驱，再映射到从零开始的数组。
    return entries_[index - base - 1].term();
}

StatusOr<std::vector<proto::LogEntry>> RaftLog::slice(Index from, std::size_t maxBytes) const {
    const Index base = snapshot_.lastIncludedIndex;
    if (from <= base) {
        return StatusOr<std::vector<proto::LogEntry>>(Status::NotFound);
    }

    const Index offset = from - base - 1;
    // 等于数组长度表示日志已经追平，仍是合法起点。
    if (offset > entries_.size()) {
        return StatusOr<std::vector<proto::LogEntry>>(Status::InvalidRequest);
    }

    std::vector<proto::LogEntry> batch;
    // 不跳过超预算的条目，保证返回批次从请求位置连续开始。
    for (std::size_t i = offset; i < entries_.size(); ++i) {
        const auto bytes = entries_[i].ByteSizeLong();
        if (bytes > maxBytes) {
            break;
        }
        batch.push_back(entries_[i]);
        maxBytes -= bytes;
    }
    return StatusOr<std::vector<proto::LogEntry>>(std::move(batch));
}

StatusOr<proto::LogEntry> RaftLog::entryAt(Index index) const {
    const Index base = snapshot_.lastIncludedIndex;
    if (index <= base || index > lastIndex()) {
        return StatusOr<proto::LogEntry>(Status::NotFound);
    }
    return StatusOr<proto::LogEntry>(entries_[index - base - 1]);
}

Status RaftLog::truncateAndAppend(Index first, std::vector<proto::LogEntry> suffix, Index committed) {
    // step.1 校验截断范围。比较 first - 1 避免 lastIndex() + 1 回绕。
    const Index base = snapshot_.lastIncludedIndex;
    const Index last = lastIndex();
    if (committed < base || committed > last || first <= committed || first - 1 > last) {
        return Status::InvalidRequest;
    }

    // step.2 先检查整批的索引和任期，避免后续条目非法时已经切掉原后缀。
    Index previous = first - 1;
    // 前驱可能已压缩成快照边界，此时 termAt 仍能提供任期。
    Term term = *termAt(previous);
    for (const auto& entry : suffix) {
        if (entry.index() <= previous || entry.index() - previous != 1 ||
            entry.term() == 0 || entry.term() < term) {
            return Status::InvalidRequest;
        }
        previous = entry.index();
        term = entry.term();
    }

    // step.3 确保空间后才替换后缀。单条追加沿用 vector 的摊销增长。
    const std::size_t keep = first - base - 1;
    if (suffix.size() > entries_.max_size() - keep) {
        return Status::InvalidRequest;
    }
    const auto required = keep + suffix.size();
    if (required > entries_.capacity()) {
        const auto capacity = entries_.capacity();
        const auto growth = capacity > entries_.max_size() / 2 ? entries_.max_size() : capacity * 2;
        entries_.reserve(required > growth ? required : growth);
    }
    entries_.erase(entries_.begin() + keep, entries_.end());
    entries_.insert(entries_.end(), std::make_move_iterator(suffix.begin()),
                    std::make_move_iterator(suffix.end()));
    return Status::Ok;
}

Status RaftLog::compact(Index through, Index committed) {
    const Index base = snapshot_.lastIncludedIndex;
    if (through < base || through > committed || committed > lastIndex()) {
        return Status::InvalidRequest;
    }

    // 删除实体条目前先记下边界任期，供下一条日志验证前驱。
    const Term term = *termAt(through);
    entries_.erase(entries_.begin(), entries_.begin() + (through - base));
    snapshot_ = {through, term};
    return Status::Ok;
}

}  // namespace statekv
