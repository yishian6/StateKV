#include "group_proposal.h"

#include <cstdio>
#include <stdexcept>
#ifdef STATEKV_TEST_SMALL_SEGMENTS
#include "batch_probe.h"
#endif

namespace statekv {
namespace {
struct GroupScope {
    explicit GroupScope(AppendGroup& group) {
        if (activeGroup) throw std::logic_error("nested group proposal");
        activeGroup = &group;
    }
    ~GroupScope() { activeGroup = nullptr; }
    GroupScope(const GroupScope&) = delete;
    GroupScope& operator=(const GroupScope&) = delete;
};

struct BatchCompletion {
    std::vector<ProposalQueue::Attempt> ids;
    std::size_t bound = 0;
    bool valid = true;
};
}  // namespace

Status statusFromResultCode(nuraft::cmd_result_code code) {
    switch (code) {
        case nuraft::cmd_result_code::NOT_LEADER:
            return Status::NotLeader;
        case nuraft::cmd_result_code::TIMEOUT:
            return Status::Timeout;
        default:
            return Status::Unavailable;
    }
}

bool tryGroupProposal(nuraft::raft_server& raft, const std::shared_ptr<ProposalQueue>& queue,
                      const ProposalQueue::Item& first, std::vector<ProposalQueue::Item>& extra) {
#ifdef STATEKV_TEST_SMALL_SEGMENTS
    BatchProbe probe;
    if (!probe.prepare()) return false;
    const bool drain = probe.drain;
    if (drain) extra = queue->drainAfter(first);
#else
    constexpr bool drain = true;
#endif
    if (drain && extra.empty()) return false;
    std::vector<nuraft::ptr<nuraft::buffer>> logs;
    const auto add = [&](const ProposalQueue::Item& item) {
        auto data = nuraft::buffer::alloc(sizeof(std::uint32_t) + item.command.size());
        if (!data) throw std::runtime_error("group allocation failed");
        nuraft::buffer_serializer(data).put_str(item.command);
        logs.push_back(data);
    };
    std::shared_ptr<BatchCompletion> batch;
    try {
        batch = std::make_shared<BatchCompletion>();
        batch->ids.reserve(SegmentedWal::kGroupEntries);
        batch->ids.push_back(first.id);
        for (const auto& item : extra) batch->ids.push_back(item.id);
        add(first);
        for (const auto& item : extra) add(item);
#ifdef STATEKV_TEST_SMALL_SEGMENTS
        while (!drain && logs.size() < 3) {
            ProposalQueue::Item next;
            if (!queue->take(next)) return true;  // close 已接管所有等待者。
            batch->ids.push_back(next.id);
            add(next);
        }
#endif
        nuraft::raft_server::req_ext_params params;
        const auto term = raft.get_term();
        params.expected_term_ = term;
        // 锁定版本在 append_entries_ext 返回前按输入顺序调用，只有提案线程写 bound。
        params.after_precommit_ = [&, queue, batch, term](const auto& event) {
            if (batch->bound >= batch->ids.size() || event.log_term != term ||
                !queue->bind(batch->ids[batch->bound], event.log_term, event.log_idx)) {
                batch->valid = false;
                return;
            }
            ++batch->bound;
#ifdef STATEKV_TEST_SMALL_SEGMENTS
            if (probe.race && batch->bound == 1) probe.config.start(raft, event.log_idx);
#endif
        };
        auto result = [&] {
#ifdef STATEKV_TEST_SMALL_SEGMENTS
            if (!sharedProbeEnabled()) return raft.append_entries_ext(logs, params);
#endif
            AppendGroup group{logs, term};
            GroupScope scope(group);
            auto response = raft.append_entries_ext(logs, params);
            if (response && response->get_accepted() && !group.durable)
                throw std::runtime_error("accepted without durable group");
#ifdef STATEKV_TEST_SMALL_SEGMENTS
            std::fprintf(stderr, "group_probe records=%zu syncs=%u\n",
                         group.entries.size(), group.syncs);
#endif
            return response;
        }();
        if (!result || !result->get_accepted()) {
            queue->finishBatch(batch->ids, result ? statusFromResultCode(result->get_result_code())
                                                  : Status::Unavailable);
            return true;
        }
        if (statekv_count_proposal) statekv_count_proposal(logs.size());
        // 每个提案线程只记录首次落盘，供部署时确认开关实际生效。
        static thread_local bool reported = false;
        if (!reported && logs.size() > 1 && drain) {
            std::fprintf(stderr, "wal_group_commit first_batch_records=%zu\n", logs.size());
            reported = true;
        }
        const bool mapped = batch->valid && batch->bound == batch->ids.size();
#ifdef STATEKV_TEST_SMALL_SEGMENTS
        if (probe.race) probe.config.verify(raft, logs.size());
        std::fprintf(stderr, "batch_probe bound=%zu valid=%d\n", batch->bound, mapped);
#endif
        result->when_ready([queue, batch, mapped](
                nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>& response,
                nuraft::ptr<std::exception>& error) {
            const auto code = response.get_result_code();
            const bool ok = mapped && !error && response.get_accepted() &&
                            code == nuraft::cmd_result_code::OK;
            queue->finishBatch(batch->ids, ok ? Status::Ok : statusFromResultCode(code));
        });
    } catch (...) {
        if (batch && !batch->ids.empty()) {
            queue->finishBatch(batch->ids, Status::Unavailable);
        } else {
            for (const auto& item : extra)
                queue->finish(item.id, {Status::Unavailable, {}, 0, 0});
        }
        throw;
    }
    return true;
}
}  // namespace statekv
