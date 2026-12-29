#pragma once

#include <memory>
#include <libnuraft/nuraft.hxx>
#include "raft/proposal_queue.h"
#include "wal/segmented_wal.h"

namespace statekv {
/// 仅提案线程持有。输入缓冲区身份、顺序和任期均须与同步调用一致。
struct AppendGroup {
    const std::vector<nuraft::ptr<nuraft::buffer>>& logs;
    Term term;
    Index first = 0;
    std::vector<WalEntry> entries{};
#ifdef STATEKV_TEST_SMALL_SEGMENTS
    unsigned syncs = 0;
#endif
    bool durable = false;
};
inline thread_local AppendGroup* activeGroup = nullptr;

// 压测包通过 LD_PRELOAD 提供计数器，普通服务端没有计数器依赖。
extern "C" void statekv_count_proposal(std::size_t entries) __attribute__((weak));

Status statusFromResultCode(nuraft::cmd_result_code code);

/// 仅从单个提案工作线程调用。无可合并请求时返回 false，由调用者单条提交。
bool tryGroupProposal(nuraft::raft_server& raft, const std::shared_ptr<ProposalQueue>& queue,
                      const ProposalQueue::Item& first, std::vector<ProposalQueue::Item>& extra);
}  // namespace statekv
