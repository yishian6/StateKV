#pragma once

#include "batch_probe.h"
#include "read_index_probe.h"
#include "command.pb.h"

namespace statekv::hooks {

inline void configure(SegmentedWal::Options& storage) { storage.segment_size = 1024; }

inline void configure(nuraft::raft_params& params, bool& batch, bool& shared) {
    const char* scenario = std::getenv("SKV_FAULT");
    batch = scenario && std::string_view(scenario) == "batch";
    shared = sharedProbeEnabled();
    const char* batch_fault = std::getenv("SKV_BATCH_FAULT");
    if ((scenario && (std::string_view(scenario).find("snapshot") == 0 ||
                      std::string_view(scenario) == "read_index_rpc")) ||
        (batch_fault && std::string_view(batch_fault) == "batch_apply_snapshot")) {
        params.snapshot_distance_ = 12;
        params.reserved_log_items_ = 4;
    }
}

inline bool dropEvent(nuraft::cb_func::Type type, nuraft::cb_func::Param* param) {
    using Callback = nuraft::cb_func;
#ifdef STATEKV_BATCH_APPLY
    if (readIndexProbeEnabled()) {
        if (type == Callback::ProcessReq) {
            auto& request = *static_cast<nuraft::req_msg*>(param->ctx);
            if (request.get_type() != nuraft::msg_type::client_request &&
                readIndexProbeFlag(".index-isolate")) return true;
            if (request.get_type() == nuraft::msg_type::append_entries_request &&
                request.log_entries().empty()) pauseReadIndexProbe(".index-response");
        }
        if (type == Callback::RequestAppendEntries &&
            (readIndexProbeFlag(".index-block") || readIndexProbeFlag(".index-isolate")))
            return true;
        if (type == Callback::GotAppendEntryRespFromPeer && readIndexProbeFlag(".index-block"))
            std::fprintf(stderr, "read_index_previous_reply peer=%d\n", param->peerId);
    }
#endif
    if (type == Callback::HeartBeat) {
        const auto* mode = std::getenv("SKV_BATCH_FAULT");
        if (mode && (std::string_view(mode) == "group_slow" ||
                     std::string_view(mode) == "batch_slow" ||
                     std::string_view(mode) == "single_slow"))
            std::fprintf(stderr, "probe_heartbeat\n");
    }
    return false;
}

inline void beforeApply() {
#ifdef STATEKV_BATCH_APPLY
    if (readIndexProbeEnabled()) pauseReadIndexProbe(".index-apply");
#endif
}

inline void applied(Index first, std::size_t count) {
    std::fprintf(stderr, "apply_probe first=%llu count=%zu\n",
                 static_cast<unsigned long long>(first), count);
    const char* fault = std::getenv("SKV_BATCH_FAULT");
    if (fault && std::string_view(fault) == "batch_apply_crash" && std::getenv("SKV_TRIGGER") &&
        std::rename((std::string(std::getenv("SKV_TRIGGER")) + ".hit").c_str(),
                    (std::string(std::getenv("SKV_TRIGGER")) + ".crashed").c_str()) == 0)
        std::_Exit(87);
}

inline void followerAppend(Index first, std::size_t count) {
    std::fprintf(stderr, "follower_batch first=%llu count=%zu\n",
                 static_cast<unsigned long long>(first), count);
}

inline void snapshotFrozen(bool async, Index index) {
    const auto* path = std::getenv("SKV_TRIGGER");
    if (!async || !path) return;
    const auto gate = std::string(path) + ".snapshot-block";
    if (!std::filesystem::exists(gate)) return;
    std::fprintf(stderr, "snapshot_frozen index=%llu\n", static_cast<unsigned long long>(index));
    using Clock = std::chrono::steady_clock;
    const auto deadline = Clock::now() + std::chrono::seconds(15);
    while (std::filesystem::exists(gate)) {
        if (Clock::now() >= deadline) std::_Exit(EXIT_FAILURE);
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
}

inline void submitted(bool tracked, Status status) {
    if (tracked && status == Status::Ok) std::fprintf(stderr, "probe_enqueued\n");
}

inline void readStarted(std::size_t count) {
    if (readIndexProbeEnabled()) std::fprintf(stderr, "read_index_rpc count=%zu\n", count);
}

#ifdef STATEKV_BATCH_APPLY
inline bool intercept(nuraft::raft_server& raft, ProposalQueue& proposals,
                      const ProposalQueue::Item& item) {
    if (!readIndexProbeEnabled()) return false;
    v4::Command command;
    if (!command.ParseFromString(item.command) || command.op() != v4::Command::OP_GET ||
        command.key() != "read-index-test") return false;
    const auto round = raft.start_read_index();
    using Phase = nuraft::raft_server::read_index_status;
    Phase last = Phase::invalid;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(900);
    while (round && std::chrono::steady_clock::now() < deadline) {
        nuraft::ulong index = 0;
        const auto phase = raft.check_read_index(round, index);
        if (phase == Phase::ready) {
            auto consumed = index;
            if (raft.check_read_index(round, consumed) != Phase::invalid || consumed)
                throw std::logic_error("read index round was reusable");
            proposals.finish(item.id, {Status::Ok, "read-index-test", index, 0});
            return true;
        }
        if (phase == Phase::invalid) break;
        if (phase != last) {
            std::fprintf(stderr, "%s\n", phase == Phase::awaiting_apply
                ? "read_index_awaiting_apply" : "read_index_awaiting_quorum");
            last = phase;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    proposals.finish(item.id, {round ? Status::Timeout : Status::Unavailable, {}, 0, 0});
    return true;
}
#else
inline bool intercept(nuraft::raft_server&, ProposalQueue&, const ProposalQueue::Item&) {
    return false;
}
#endif

}  // namespace statekv::hooks
