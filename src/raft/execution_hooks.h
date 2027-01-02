#pragma once

#include "group_proposal.h"

// 只有恢复测试目标可见故障实现。普通构建没有环境变量、等待点或可变回调表。
#ifdef STATEKV_RECOVERY_TEST
#include "recovery_hooks.h"
#else
namespace statekv::hooks {

inline void configure(SegmentedWal::Options&) {}
inline void configure(nuraft::raft_params&, bool&, bool&) {}
inline bool dropEvent(nuraft::cb_func::Type, nuraft::cb_func::Param*) { return false; }
inline void beforeApply() {}
inline void applied(Index, std::size_t) {}
inline void followerAppend(Index, std::size_t) {}
inline void snapshotFrozen(bool, Index) {}
inline void submitted(bool, Status) {}
inline void readStarted(std::size_t) {}
inline bool intercept(nuraft::raft_server&, ProposalQueue&, const ProposalQueue::Item&) {
    return false;
}

inline constexpr bool drainOnTake = true;
struct Batch {
    static constexpr bool drain = true;
    bool prepare(ProposalQueue&, const ProposalQueue::Item&, std::vector<ProposalQueue::Item>&) {
        return true;
    }
    static constexpr bool bypassGroupCommitForTest() { return false; }
    void bound(nuraft::raft_server&, std::size_t, Index) {}
    void appended(std::size_t) {}
    void verify(nuraft::raft_server&, std::size_t, std::size_t, bool) {}
};

}  // namespace statekv::hooks
#endif
