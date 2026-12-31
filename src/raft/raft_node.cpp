/**
 * @file raft_node.cpp
 * @brief 实现 NuRaft 状态管理、状态机桥接、提案队列与三节点引导。
 */

#include "../common/write_trace.h"
#include "statekv/raft/raft_node.h"

#include <atomic>
#include <algorithm>
#include <cstdlib>
#include <cstdio>
#include <rocksdb/db.h>
#include <rocksdb/write_batch.h>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <libnuraft/nuraft.hxx>
#ifdef STATEKV_BATCH_APPLY
#include <libnuraft/commit_batch.hxx>
extern "C" void statekv_count_apply(std::size_t) __attribute__((weak));
#endif
#include <libnuraft/snapshot_sync_req.hxx>
#include <optional>

#include "command.pb.h"
#include "disk_log_store.h"
#include "log_compaction.h"
#include "snapshot_store.h"
#include "snapshot_install.h"
#include "snapshot_source.h"
#include "snapshot_worker.h"
#include <filesystem>
#include "proposal_queue.h"
#include "group_proposal.h"
#ifdef STATEKV_TEST_SMALL_SEGMENTS
#include "batch_probe.h"
#ifdef STATEKV_BATCH_APPLY
#include "read_index_probe.h"
#endif
#endif
#include "statekv/kv/state_machine.h"

namespace statekv {
namespace {

constexpr std::uint32_t kApplyReplyFormatVersion = 1;

statekv::v4::ApplyReply::Status toProtoStatus(Status status) {
    switch (status) {
        case Status::Ok:
            return statekv::v4::ApplyReply::OK;
        case Status::NotFound:
            return statekv::v4::ApplyReply::NOT_FOUND;
        case Status::Conflict:
            return statekv::v4::ApplyReply::CONFLICT;
        case Status::NotLeader:
            return statekv::v4::ApplyReply::NOT_LEADER;
        case Status::Timeout:
            return statekv::v4::ApplyReply::TIMEOUT;
        case Status::Busy:
            return statekv::v4::ApplyReply::BUSY;
        case Status::InvalidRequest:
            return statekv::v4::ApplyReply::INVALID_REQUEST;
        case Status::Unavailable:
            return statekv::v4::ApplyReply::UNAVAILABLE;
        case Status::StaleRequest:
            return statekv::v4::ApplyReply::STALE_REQUEST;
        case Status::Corruption:
            return statekv::v4::ApplyReply::CORRUPTION;
    }
    return statekv::v4::ApplyReply::UNAVAILABLE;
}

Status fromProtoStatus(statekv::v4::ApplyReply::Status status) {
    switch (status) {
        case statekv::v4::ApplyReply::OK:
            return Status::Ok;
        case statekv::v4::ApplyReply::NOT_FOUND:
            return Status::NotFound;
        case statekv::v4::ApplyReply::CONFLICT:
            return Status::Conflict;
        case statekv::v4::ApplyReply::NOT_LEADER:
            return Status::NotLeader;
        case statekv::v4::ApplyReply::TIMEOUT:
            return Status::Timeout;
        case statekv::v4::ApplyReply::BUSY:
            return Status::Busy;
        case statekv::v4::ApplyReply::INVALID_REQUEST:
            return Status::InvalidRequest;
        case statekv::v4::ApplyReply::UNAVAILABLE:
            return Status::Unavailable;
        case statekv::v4::ApplyReply::STALE_REQUEST:
            return Status::StaleRequest;
        case statekv::v4::ApplyReply::CORRUPTION:
            return Status::Corruption;
        case statekv::v4::ApplyReply::STATUS_UNSPECIFIED:
        default:
            return Status::Unavailable;
    }
}

nuraft::ptr<nuraft::buffer> encodeApplyResult(const ApplyResult& result) {
    statekv::v4::ApplyReply reply;
    reply.set_format_version(kApplyReplyFormatVersion);
    reply.set_status(toProtoStatus(result.status));
    reply.set_value(result.value);
    reply.set_revision(result.revision);
    reply.set_leader_hint(result.leader_hint);
    std::string bytes;
    if (!reply.SerializeToString(&bytes)) {
        return nullptr;
    }
    auto buffer = nuraft::buffer::alloc(bytes.size());
    if (!buffer) {
        return nullptr;
    }
    std::memcpy(buffer->data(), bytes.data(), bytes.size());
    buffer->pos(0);
    return buffer;
}

bool decodeApplyResult(const nuraft::buffer& buffer, ApplyResult& result) {
    const std::string bytes(reinterpret_cast<const char*>(buffer.data()), buffer.size());
    statekv::v4::ApplyReply reply;
    if (!reply.ParseFromString(bytes) || reply.format_version() != kApplyReplyFormatVersion) {
        return false;
    }
    result.status = fromProtoStatus(reply.status());
    result.value = reply.value();
    result.revision = reply.revision();
    result.leader_hint = reply.leader_hint();
    return true;
}

class StateManager final : public nuraft::state_mgr {
public:
    StateManager(std::int32_t id, std::string endpoint,
                 nuraft::ptr<nuraft::log_store> log_store,
                 std::function<void(int)> on_exit)
        : id_(id), log_store_(std::move(log_store)), on_exit_(std::move(on_exit)) {
        self_ = nuraft::cs_new<nuraft::srv_config>(id, endpoint);
        config_ = nuraft::cs_new<nuraft::cluster_config>();
        config_->get_servers().push_back(self_);
    }

    bool open(const RaftNodeOptions& options, bool recovery = false) {
        rocksdb::Options db_options;
        db_options.create_if_missing = options.fresh;
        db_options.error_if_exists = options.fresh;
        rocksdb::DB* db = nullptr;
        if (!rocksdb::DB::Open(db_options, options.data_dir + "/raft_meta", &db).ok()) {
            return false;
        }
        db_.reset(db);
        const std::string identity = "v1/" + std::to_string(id_) + "/" + options.cluster_id;
        if (options.fresh) {
            rocksdb::WriteBatch batch;
            const auto initial = nuraft::cs_new<nuraft::srv_state>();
            return batch.Put("identity", identity).ok() &&
                   batch.Put("state", bytes(initial->serialize())).ok() &&
                   batch.Put("config", bytes(config_->serialize())).ok() &&
                   batch.Put("install", "none").ok() && db_->Write(syncOptions(), &batch).ok();
        }
        std::string saved, state, config, intent;
        if (!get("identity", saved) || saved != identity || !get("install", intent) ||
            (!recovery && intent != "none") || !get("state", state) || !get("config", config) ||
            state.size() != nuraft::srv_state().serialize()->size() ||
            config.empty() || config.size() > 1024 * 1024) return false;
        try {
            state_ = nuraft::srv_state::deserialize(*buffer(state));
            config_ = nuraft::cluster_config::deserialize(*buffer(config));
            if (!state_ || !config_ || bytes(config_->serialize()) != config ||
                bytes(state_->serialize()) != state) return false;
            std::set<int> seen;
            for (const auto& srv : config_->get_servers()) {
                if (!srv || srv->is_new_joiner() || srv->is_learner() ||
                    !seen.insert(srv->get_id()).second) return false;
                const auto found = std::find_if(options.members.begin(), options.members.end(),
                    [&](const RaftMember& m) {
                        return static_cast<int>(m.id) == srv->get_id() &&
                            m.host + ":" + std::to_string(m.raft_port) == srv->get_endpoint();
                    });
                if (found == options.members.end()) return false;
            }
            return seen.size() == options.members.size();
        } catch (const std::exception&) {
            return false;
        }
    }

    nuraft::ptr<nuraft::cluster_config> load_config() override {
        std::lock_guard<std::mutex> lock(mutex_);
        return config_;
    }

    void save_config(const nuraft::cluster_config& config) override {
        auto encoded = config.serialize();
        std::lock_guard<std::mutex> lock(mutex_);
        persist("config", encoded);
        config_ = nuraft::cluster_config::deserialize(*encoded);
    }

    void save_state(const nuraft::srv_state& state) override {
        auto encoded = state.serialize();
        std::lock_guard<std::mutex> lock(mutex_);
        persist("state", encoded);
        state_ = nuraft::srv_state::deserialize(*encoded);
    }

    nuraft::ptr<nuraft::srv_state> read_state() override {
        std::lock_guard<std::mutex> lock(mutex_);
        return state_;
    }

    rocksdb::DB& metadata() { return *db_; }

    void attach(nuraft::ptr<nuraft::log_store> store) { log_store_ = std::move(store); }

    nuraft::ptr<nuraft::log_store> load_log_store() override { return log_store_; }

    std::int32_t server_id() override { return id_; }

    void system_exit(const int exit_code) override {
        if (on_exit_) {
            on_exit_(exit_code);
        }
    }

private:
    static rocksdb::WriteOptions syncOptions() {
        rocksdb::WriteOptions options;
        options.sync = true;
        return options;
    }

    static std::string bytes(const nuraft::ptr<nuraft::buffer>& data) {
        return {reinterpret_cast<const char*>(data->data_begin()), data->size()};
    }

    static nuraft::ptr<nuraft::buffer> buffer(const std::string& data) {
        auto result = nuraft::buffer::alloc(data.size());
        std::memcpy(result->data_begin(), data.data(), data.size());
        return result;
    }

    bool get(const char* key, std::string& value) {
        return db_->Get(rocksdb::ReadOptions(), key, &value).ok();
    }

    void persist(const char* key, const nuraft::ptr<nuraft::buffer>& data) {
        if (!db_->Put(syncOptions(), key, bytes(data)).ok()) {
            // void 回调不能返回失败，禁止 NuRaft 在未同步的任期或配置上继续发包。
            system_exit(1);
            std::_Exit(EXIT_FAILURE);
        }
    }

    std::unique_ptr<rocksdb::DB> db_;
    std::int32_t id_;
    nuraft::ptr<nuraft::log_store> log_store_;
    nuraft::ptr<nuraft::srv_config> self_;
    nuraft::ptr<nuraft::cluster_config> config_;
    nuraft::ptr<nuraft::srv_state> state_;
    std::function<void(int)> on_exit_;
    std::mutex mutex_;
};

std::string bytesOf(const nuraft::ptr<nuraft::buffer>& data) {
    return {reinterpret_cast<const char*>(data->data_begin()), data->size()};
}

bool decodeCommand(nuraft::buffer& data, std::string& command) {
    try {
        nuraft::buffer_serializer serializer(data);
        command = serializer.get_str();
        return serializer.pos() == data.size();
    } catch (const std::exception&) {
        return false;
    }
}

// NuRaft 3.0.0 在同一 process_req 调用栈内同步执行 ProcessReq 和 SaveSnapshot。
// 只传递来源编号，不保留 req 指针。接收会话由 Raft 锁串行驱动，等待暂停期间冻结候选代。
class OnlineInstall {
public:
    OnlineInstall(RaftNodeOptions options, KVStateMachine& machine,
                  const std::shared_ptr<StateManager>& manager)
        : progress(machine.appliedIndex()), options_(std::move(options)),
          machine_(machine), manager_(manager) {
        if (options.async_snapshot) worker = std::make_unique<SnapshotWorker>();
    }

    std::unique_ptr<SnapshotWorker> worker;
    // 本地捕获到入队和远端最后一块的接收只能有一方进入。网络线程只尝试加锁。
    std::mutex admission;
    std::atomic<bool> installing{false};

    // launcher 返回前网络可能已接入。只发布一次弱引用，避免与共识对象互相持有。
    void attach(const nuraft::ptr<nuraft::raft_server>& raft) {
        raft_ = raft;
        attached_.store(true, std::memory_order_release);
    }

    NodeId nodeId() const { return options_.node_id; }

    nuraft::cb_func::ReturnCode event(nuraft::cb_func::Type type, nuraft::cb_func::Param* param) {
        using Callback = nuraft::cb_func;
#if defined(STATEKV_TEST_SMALL_SEGMENTS) && defined(STATEKV_BATCH_APPLY)
        if (readIndexProbeEnabled()) {
            if (type == Callback::ProcessReq) {
                auto& request = *static_cast<nuraft::req_msg*>(param->ctx);
                if (request.get_type() != nuraft::msg_type::client_request &&
                    readIndexProbeFlag(".index-isolate")) return Callback::ReturnNull;
                if (request.get_type() == nuraft::msg_type::append_entries_request &&
                    request.log_entries().empty()) pauseReadIndexProbe(".index-response");
            }
            if (type == Callback::RequestAppendEntries &&
                (readIndexProbeFlag(".index-block") || readIndexProbeFlag(".index-isolate")))
                return Callback::ReturnNull;
            if (type == Callback::GotAppendEntryRespFromPeer && readIndexProbeFlag(".index-block"))
                std::fprintf(stderr, "read_index_previous_reply peer=%d\n", param->peerId);
        }
#endif
#ifdef STATEKV_TEST_SMALL_SEGMENTS
        if (type == Callback::HeartBeat) {
            const auto* mode = std::getenv("SKV_BATCH_FAULT");
            if (mode && (std::string_view(mode) == "group_slow" ||
                         std::string_view(mode) == "batch_slow" ||
                         std::string_view(mode) == "single_slow"))
                std::fprintf(stderr, "probe_heartbeat\n");
        }
#endif
        if (type == Callback::BecomeLeader || type == Callback::BecomeFollower) {
            const auto us = std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now().time_since_epoch()).count();
            std::fprintf(stderr, "raft_role us=%lld node=%d role=%s term=%llu leader=%d\n",
                         static_cast<long long>(us), param->myId,
                         type == Callback::BecomeLeader ? "leader" : "follower",
                         param->ctx ? static_cast<unsigned long long>(
                             *static_cast<const nuraft::ulong*>(param->ctx)) : 0ULL,
                         param->leaderId);
        }
#ifdef STATEKV_WRITE_TRACE
        // NuRaft 在应用、回调和快照检查后通知，ctx 指向局部 uint64_t。
        if (type == Callback::StateMachineExecution && param->ctx)
            trace::mark('C', *static_cast<const std::uint64_t*>(param->ctx));
        if (type == Callback::GotAppendEntryRespFromPeer && param->ctx)
            trace::mark('A', *static_cast<const nuraft::ulong*>(param->ctx));
#endif
        struct Source { int peer; Term term; };
        static thread_local Source source{};
        if (type == Callback::ProcessReq) {
            const auto& req = *static_cast<nuraft::req_msg*>(param->ctx);
            source = req.get_type() == nuraft::msg_type::install_snapshot_request
                ? Source{req.get_src(), req.get_term()} : Source{};
        }
        if (type != Callback::SaveSnapshot) return Callback::Ok;
        auto& req = *static_cast<nuraft::snapshot_sync_req*>(param->ctx);
        const auto request = std::exchange(source, Source{});
        if (!attached_.load(std::memory_order_acquire)) return Callback::ReturnNull;
        const int peer = request.peer;
        if (pending_ || peer <= 0 || NodeId(peer) == options_.node_id ||
            std::none_of(options_.members.begin(), options_.members.end(),
                         [peer](const auto& m) { return m.id == NodeId(peer); }))
            return Callback::ReturnNull;
        auto& snapshot = req.get_snapshot();
        Index id = req.get_offset();
        if (!id) {
            KVStateMachine::Options source_options;
            source_options.cluster_id = options_.cluster_id;
            source_options.db_path = options_.data_dir;
            source_options.node_id = peer;
            receiver_ = std::make_unique<SnapshotStream>(source_options, progress.load());
            peer_ = peer;
            term_ = request.term;
        }
        if (!receiver_ || peer_ != peer || term_ != request.term) return Callback::ReturnNull;
        const auto result = receiver_->save(snapshot, id, req.get_data(), !id, req.is_done());
        if (result != Status::Ok) {
            receiver_.reset();
            if (result == Status::Unavailable) std::_Exit(EXIT_FAILURE);
            return Callback::ReturnNull;
        }
        if (req.is_done()) {
            if (worker) {
                // SaveSnapshot 持有 Raft 主锁。后台完成回调也需要这把锁，只能拒绝并让对端重试。
                std::unique_lock<std::mutex> guard(admission, std::try_to_lock);
                if (!guard || worker->busy()) {
                    receiver_.reset();
                    return Callback::ReturnNull;
                }
                installing.store(true);
            }
            auto staged = receiver_->stage(options_.node_id);
            receiver_.reset();
            if (staged.status() != Status::Ok) std::_Exit(EXIT_FAILURE);
            pending_ = std::move(staged).value();
        }
        // SaveSnapshot 是库唯一允许拒绝该块的入口。随后默认 save_logical_snp_obj 保留此编号。
        req.set_offset(id);
        return Callback::Ok;
    }

    StatusOr<Term> prepare(Index index) {
        using Result = StatusOr<Term>;
        if (!pending_ || pending_->index() != index) return Result(Status::StaleRequest);
        // 到这里 NuRaft 已暂停 Apply，直到安装完成或拒绝才会恢复。
        // 后台任务在接收最后一块时已被排除，不持 Raft 主锁等待工作线程。
        installing.store(false);
        auto manager = manager_.lock();
        auto raft = raft_.lock();
        if (!manager || !raft) return Result(Status::Unavailable);
        // NuRaft 暂停应用前会释放 Raft 锁，期间任期、目标提交位置都可能推进。
        if (term_ != raft->get_term() || index <= raft->get_target_committed_log_idx()) {
            pending_.reset();
            return Result(Status::StaleRequest);
        }
        const auto status = SnapshotInstall::prepare(manager->metadata(), options_, *pending_,
                                                     machine_.appliedIndex());
        if (status == Status::StaleRequest) pending_.reset();
        if (status != Status::Ok) return Result(status);
        return Result(pending_->term());
    }

    StatusOr<std::unique_ptr<SnapshotStream>> activate(const nuraft::snapshot& s) {
        using Result = StatusOr<std::unique_ptr<SnapshotStream>>;
        auto manager = manager_.lock();
        if (!manager || !pending_ || pending_->index() != s.get_last_log_idx() ||
            pending_->term() != s.get_last_log_term()) return Result(Status::Corruption);
        KVStateMachine::Options work;
        work.cluster_id = options_.cluster_id;
        work.node_id = options_.node_id;
        work.db_path = options_.data_dir + "/snapshots/" + pending_->generation() + "/work";
        KVStateMachine::Prefix prefix{};
        std::memcpy(prefix.data(), pending_->prefix().data(), prefix.size());
        auto status = machine_.activateCheckpoint(work, pending_->index(), prefix);
        if (status != Status::Ok) return Result(status);
        status = SnapshotInstall::finish(manager->metadata(), options_, *pending_);
        if (status != Status::Ok) return Result(status);
        progress.store(pending_->index());
        pending_.reset();
        return SnapshotStream::sender(SnapshotStore(options_.data_dir, options_.cluster_id,
                                                     options_.node_id, machine_));
    }

    SnapshotStore snapshots() const {
        return SnapshotStore(options_.data_dir, options_.cluster_id, options_.node_id, machine_);
    }

    // 只有唯一后台任务可提前持久化恢复边界。安装与下一轮回收均被排除，
    // 已提交区间不可改写，崩溃时仍由实际 WAL 清单选择新旧边界。
    Status prepareBackground(const SegmentedWal& wal, Index through) {
        auto manager = manager_.lock();
        if (!manager) return Status::Unavailable;
        prepared_start_ = wal.startIndex();
        return prepareLogCompaction(manager->metadata(), wal, through, published);
    }

    Status compact(const SegmentedWal& wal, Index through) {
        auto manager = manager_.lock();
        if (!manager) return Status::Unavailable;
        if (!authorized || through != authorized) return Status::StaleRequest;
        authorized = 0;
        if (worker) {
            const auto term = wal.termAt(published.index);
            return wal.startIndex() == prepared_start_ && term.status() == Status::Ok &&
                   term.value() == published.term ? Status::Ok : Status::Corruption;
        }
        return prepareLogCompaction(manager->metadata(), wal, through, published);
    }

    // NuRaft 3.0.0 在快照完成回调内同步调用 compact_async。
    Index reserved = 0;
    Index authorized = 0;
    SnapshotBoundary published;
    std::atomic<Index> progress;

private:
    Index prepared_start_ = 0;
    RaftNodeOptions options_;
    KVStateMachine& machine_;
    std::weak_ptr<StateManager> manager_;
    std::atomic<bool> attached_{false};
    std::weak_ptr<nuraft::raft_server> raft_;
    int peer_ = 0;
    Term term_ = 0;
    std::unique_ptr<SnapshotStream> receiver_;
    std::optional<v4::SnapshotManifest> pending_;
};

class StateMachineBridge final : public nuraft::state_machine
#ifdef STATEKV_BATCH_APPLY
                              , public nuraft::commit_batch
#endif
{
public:
    StateMachineBridge(KVStateMachine& machine, std::atomic<bool>& fatal,
                       nuraft::ptr<DiskLogStore> store, std::shared_ptr<OnlineInstall> install)
        : machine_(machine), fatal_(fatal), store_(std::move(store)), install_(std::move(install)) {}

    // 在启动 NuRaft 前设置，之后只读，生命周期覆盖所有 apply。
    std::shared_ptr<ProposalQueue> batch_queue;

#ifdef STATEKV_BATCH_APPLY
    std::size_t limit = 1;
    std::size_t batch_limit() const override { return limit; }

    // NuRaft 在应用线程上调用，与日志应用及在线快照安装串行。
    StatusOr<KVStateMachine::AppliedRead> readAt(Index index,
                                               const std::vector<std::string>& keys) {
        using Result = StatusOr<KVStateMachine::AppliedRead>;
        if (!index) return Result(Status::NotLeader);
        if (fatal_.load()) return Result(Status::Unavailable);
        std::vector<std::string_view> views(keys.begin(), keys.end());
        auto result = machine_.readApplied(index, views);
        if (result.status() == Status::Corruption || result.status() == Status::Unavailable)
            fatal_.store(true, std::memory_order_release);
        return result;
    }

    // NuRaft 独占应用循环。整批同步成功后，同一循环按索引消费结果。
    // 返回 false 时扩展立即终止节点，不进入任何成功回调。
    bool prepare_batch(nuraft::ulong first,
                       const std::vector<nuraft::ptr<nuraft::log_entry>>& logs) override {
        const auto fail = [this] { fatal_.store(true); return false; };
        if (fatal_.load() || !prepared_.empty() || logs.size() < 2 || logs.size() > limit)
            return fail();
        std::vector<KVStateMachine::Committed> entries;
        entries.reserve(logs.size());
        for (const auto& log : logs) {
            if (!log || !log->get_term() || log->get_val_type() != nuraft::app_log ||
                log->is_buf_null()) return fail();
            entries.push_back({first + entries.size(), log->get_term(), {}});
            log->get_buf().pos(0);
            if (!decodeCommand(log->get_buf(), entries.back().bytes)) return fail();
        }
#ifdef STATEKV_TEST_SMALL_SEGMENTS
        if (readIndexProbeEnabled()) pauseReadIndexProbe(".index-apply");
#endif
        auto results = machine_.applyBatch(entries);
        if (results.status() != Status::Ok || fatal_.load() ||
            results.value().size() != entries.size()) return fail();
#ifdef STATEKV_TEST_SMALL_SEGMENTS
        std::fprintf(stderr, "apply_probe first=%llu count=%zu\n",
                     static_cast<unsigned long long>(first), entries.size());
        const char* fault = std::getenv("SKV_BATCH_FAULT");
        if (fault && std::string_view(fault) == "batch_apply_crash" && std::getenv("SKV_TRIGGER") &&
            std::rename((std::string(std::getenv("SKV_TRIGGER")) + ".hit").c_str(),
                        (std::string(std::getenv("SKV_TRIGGER")) + ".crashed").c_str()) == 0)
            std::_Exit(87);
#endif
        if (statekv_count_apply) statekv_count_apply(entries.size());
        prepared_ = std::move(results).value();
        next_result_ = first;
        cursor_ = 0;
        install_->progress.store(entries.back().index);
        return true;
    }
#endif

    nuraft::ptr<nuraft::buffer> commit(const nuraft::ulong log_idx,
                                       nuraft::buffer& data) override {
        if (fatal_.load(std::memory_order_acquire)) {
            return encodeApplyResult(ApplyResult{Status::Unavailable, {}, 0, 0});
        }
#ifdef STATEKV_BATCH_APPLY
        if (!prepared_.empty()) {
            if (log_idx != next_result_ || cursor_ >= prepared_.size()) std::_Exit(EXIT_FAILURE);
            auto& result = prepared_[cursor_++];
            if (batch_queue) batch_queue->recordApplied(store_->term_at(log_idx), log_idx, result);
            auto reply = encodeApplyResult(result);
            if (!reply) std::_Exit(EXIT_FAILURE);
            ++next_result_;
            if (cursor_ == prepared_.size()) prepared_.clear();
            return reply;
        }
#endif
        std::string command;
        if (!decodeCommand(data, command)) {
            fatal_.store(true, std::memory_order_release);
            return encodeApplyResult(ApplyResult{Status::Corruption, {}, 0, 0});
        }

#ifdef STATEKV_WRITE_TRACE
        const auto read = trace::last_read;
        trace::last_read = {};
        trace::mark('X', log_idx, read.index == log_idx ? read.start : 0);
        trace::mark('Y', log_idx, read.locked);
        trace::mark('Z', log_idx, read.end);
#endif
        trace::mark('I', log_idx);
        const auto term = store_->term_at(log_idx);
#if defined(STATEKV_TEST_SMALL_SEGMENTS) && defined(STATEKV_BATCH_APPLY)
        if (readIndexProbeEnabled()) pauseReadIndexProbe(".index-apply");
#endif
        auto applied = machine_.apply(log_idx, command, term);
        if (applied.status() != Status::Ok) {
            fatal_.store(true, std::memory_order_release);
            return encodeApplyResult(ApplyResult{applied.status(), {}, 0, 0});
        }
#ifdef STATEKV_BATCH_APPLY
        if (statekv_count_apply) statekv_count_apply(1);
#endif
        trace::mark('E', log_idx);
        install_->progress.store(log_idx);
        if (batch_queue) batch_queue->recordApplied(term, log_idx, applied.value());
        return encodeApplyResult(std::move(applied).value());
    }

    void commit_config(const nuraft::ulong log_idx,
                       nuraft::ptr<nuraft::cluster_config>& config) override {
        if (fatal_.load(std::memory_order_acquire)) {
            return;
        }
        const auto encoded = config->serialize();
        const std::string_view payload(reinterpret_cast<const char*>(encoded->data_begin()),
                                       encoded->size());
        if (machine_.advanceAppliedIndex(log_idx, store_->term_at(log_idx), payload) != Status::Ok) {
            fatal_.store(true, std::memory_order_release);
        }
        if (!fatal_.load()) install_->progress.store(log_idx);
    }

    bool apply_snapshot(nuraft::snapshot& s) override {
        auto sender = install_->activate(s);
        if (sender.status() != Status::Ok) return false;
        source_.installed(nuraft::cs_new<nuraft::snapshot>(s.get_last_log_idx(), s.get_last_log_term(),
                                                           s.get_last_config()), std::move(sender).value());
        std::fprintf(stderr, "raft_install node=%u index=%llu count=%llu\n", install_->nodeId(),
                     static_cast<unsigned long long>(s.get_last_log_idx()), ++install_count_);
        if (source_.collect(install_->snapshots()) != Status::Ok)
            std::cerr << "snapshot cleanup deferred after install" << std::endl;
        return true;
    }

    nuraft::ptr<nuraft::snapshot> last_snapshot() override { return source_.latest(); }

    void restoreWork(const std::string& generation, const std::string& latest) {
        source_.restoreWork(generation, latest);
    }

    void setSnapshot(nuraft::ptr<nuraft::snapshot> snapshot, std::unique_ptr<SnapshotStream> stream) {
        source_.publish(std::move(snapshot), std::move(stream));
    }

    int read_logical_snp_obj(nuraft::snapshot& s, void*& ctx, nuraft::ulong id,
                             nuraft::ptr<nuraft::buffer>& out, bool& last) override {
        return source_.read(s, ctx, id, out, last);
    }

    void free_user_snp_ctx(void*& ctx) override { SnapshotSource::release(ctx); }

    nuraft::ulong last_commit_index() override { return install_->progress.load(); }

    using SnapshotDone = nuraft::async_result<bool>::handler_type;
    using Clock = std::chrono::steady_clock;

    void stopSnapshots() {
        if (!install_->worker) return;
        {
            std::lock_guard<std::mutex> guard(install_->admission);
            stopping_ = true;
        }
        // 完成回调持有 NuRaft 的非拥有指针，必须在 launcher 关停前排空。
        install_->worker->stop();
    }

    void create_snapshot(nuraft::snapshot& s, SnapshotDone& when_done) override {
        const auto started = Clock::now();
        const auto config = s.get_last_config();
        const Index index = s.get_last_log_idx();
        const auto reject = [&] {
            bool success = false;
            nuraft::ptr<std::exception> error;
            when_done(success, error);
        };
        std::unique_lock<std::mutex> guard(install_->admission);
        if (stopping_ || install_->installing.load() || !config || config->get_servers().size() != 3 ||
            config->get_log_idx() > index || fatal_.load() || index != machine_.appliedIndex() ||
            index <= install_->reserved || (install_->worker && install_->worker->busy()) ||
            !std::all_of(config->get_servers().begin(), config->get_servers().end(),
                         [](const auto& member) {
                             return member && !member->is_new_joiner() && !member->is_learner();
                         })) {
            guard.unlock();
            return reject();
        }
        const auto bytes = config->serialize();
        SnapshotBoundary b{index, s.get_last_log_term(), config->get_log_idx(),
            std::string(reinterpret_cast<const char*>(bytes->data_begin()), bytes->size()),
            machine_.appliedPrefix()};
        auto snapshots = install_->snapshots();
        auto captured = snapshots.capture(b);
        if (captured.status() != Status::Ok) std::_Exit(EXIT_FAILURE);
        const auto frozen = Clock::now();
        auto task = [this, snapshots, captured = std::move(captured).value(), config,
                     started, frozen, done = when_done]() mutable {
            finishSnapshot(snapshots, captured, config, started, frozen, done);
        };
        if (install_->worker) {
            if (!install_->worker->submit(std::move(task))) std::_Exit(EXIT_FAILURE);
            return;
        }
        guard.unlock();
        task();
    }

    bool chk_create_snapshot() override {
        return !fatal_.load() && (!install_->worker || !install_->worker->busy());
    }

private:
    bool stopping_ = false;

    void finishSnapshot(SnapshotStore& snapshots, const SnapshotStore::Capture& captured,
                        const nuraft::ptr<nuraft::cluster_config>& config, Clock::time_point started,
                        Clock::time_point frozen, SnapshotDone& done) {
        const auto micros = [](auto d) {
            return static_cast<long long>(std::chrono::duration_cast<std::chrono::microseconds>(d).count());
        };
        const auto& b = captured.boundary();
        SnapshotTimings phases;
        phases.checkpoint_us = micros(frozen - started);
#ifdef STATEKV_TEST_SMALL_SEGMENTS
        if (install_->worker) {
            const char* path = std::getenv("SKV_TRIGGER");
            if (path) {
                const auto gate = std::string(path) + ".snapshot-block";
                if (std::filesystem::exists(gate)) {
                    std::fprintf(stderr, "snapshot_frozen index=%llu\n", static_cast<unsigned long long>(b.index));
                    const auto deadline = Clock::now() + std::chrono::seconds(15);
                    while (std::filesystem::exists(gate)) {
                        if (Clock::now() >= deadline) std::_Exit(EXIT_FAILURE);
                        std::this_thread::sleep_for(std::chrono::milliseconds(5));
                    }
                }
            }
        }
#endif
        auto sender = SnapshotStream::finishSender(snapshots, captured, phases);
        bool success = sender.status() == Status::Ok;
        const auto published = Clock::now();
        long long prewrite_us = 0;
        if (success) {
            install_->published = b;
            const auto through = b.index - install_->reserved;
            if (install_->worker) {
                if (install_->prepareBackground(store_->committedLog(), through) != Status::Ok)
                    std::_Exit(EXIT_FAILURE);
                const auto start = Clock::now();
                if (store_->prepareCompact(through) != Status::Ok) std::_Exit(EXIT_FAILURE);
                prewrite_us = micros(Clock::now() - start);
            }
            setSnapshot(nuraft::cs_new<nuraft::snapshot>(b.index, b.term, config),
                        std::move(sender).value());
            install_->authorized = through;
        } else if (sender.status() != Status::Conflict) {
            std::cerr << "snapshot publication failed at " << b.index << std::endl;
            std::_Exit(EXIT_FAILURE);
        }
        const auto prepared = Clock::now();
        nuraft::ptr<std::exception> error;
        done(success, error);
        install_->authorized = 0;
        const auto completed = Clock::now();
        if (success && source_.collect(snapshots) != Status::Ok)
            std::cerr << "snapshot cleanup deferred at " << b.index << std::endl;
        std::fprintf(stderr, "raft_snapshot us=%lld node=%u index=%llu ok=%d publish_us=%lld callback_us=%lld "
                     "previous_us=%lld checkpoint_us=%lld verify_us=%lld inventory_us=%lld "
                     "manifest_us=%lld sender_us=%lld background=%d prepare_us=%lld cleanup_us=%lld prewrite_us=%lld\n",
                     micros(started.time_since_epoch()), static_cast<unsigned>(install_->nodeId()),
                     static_cast<unsigned long long>(b.index), success, micros(published - started),
                     micros(completed - prepared), static_cast<long long>(phases.previous_us),
                     static_cast<long long>(phases.checkpoint_us), static_cast<long long>(phases.verify_us),
                     static_cast<long long>(phases.inventory_us), static_cast<long long>(phases.manifest_us),
                     static_cast<long long>(phases.sender_us), install_->worker != nullptr,
                     micros(prepared - published) - prewrite_us, micros(Clock::now() - completed), prewrite_us);
    }

    KVStateMachine& machine_;
    std::atomic<bool>& fatal_;
    nuraft::ptr<DiskLogStore> store_;
    std::shared_ptr<OnlineInstall> install_;
    SnapshotSource source_;
    unsigned long long install_count_ = 0;
#ifdef STATEKV_BATCH_APPLY
    std::vector<ApplyResult> prepared_;
    Index next_result_ = 0;
    std::size_t cursor_ = 0;
#endif
};

}  // namespace

RaftNodeOptions::RaftNodeOptions(Profile profile) {
    // 原版 NuRaft 不提供批量提交回调和 ReadIndex，保留完整基线路径。
    if (profile == Profile::Baseline || !supportsApplyBatch(8)) return;
    group_commit = true;
    apply_batch = 8;
    follower_batch = true;
    read_index = true;
    async_snapshot = true;
}

bool RaftNodeOptions::supportsApplyBatch(std::size_t limit) noexcept {
#ifdef STATEKV_BATCH_APPLY
    static_assert(KVStateMachine::kMaxApplyBatch >= 16);
    return limit == 1 || limit == 4 || limit == 8 || limit == 16;
#else
    return limit == 1;
#endif
}

struct RaftNode::Impl {
    RaftNodeOptions options;
    KVStateMachine& machine;
    std::atomic<bool> fatal{false};
    nuraft::ptr<DiskLogStore> log_store;
    nuraft::ptr<StateManager> state_manager;
    nuraft::ptr<StateMachineBridge> state_machine;
    std::unique_ptr<nuraft::raft_launcher> launcher;
    nuraft::ptr<nuraft::raft_server> raft;

    std::mutex submit_mutex;
    bool closing = false;
    std::thread worker;
#ifdef STATEKV_BATCH_APPLY
    std::atomic<bool> read_stopping{false};
    std::thread read_worker;
#endif
    std::shared_ptr<ProposalQueue> proposals;

    std::mutex stop_mutex;
    bool stopped = false;

    Impl(RaftNodeOptions node_options, KVStateMachine& state_machine_ref)
        : options(std::move(node_options)), machine(state_machine_ref) {}

    ~Impl() { stop(); }

    static std::string endpoint(const RaftMember& member) {
        return member.host + ":" + std::to_string(member.raft_port);
    }

    const RaftMember* findMember(std::uint32_t id) const {
        for (const auto& member : options.members) {
            if (member.id == id) {
                return &member;
            }
        }
        return nullptr;
    }

    Status validate() const {
#ifndef STATEKV_BATCH_APPLY
        if (options.follower_batch || options.read_index)
            return Status::InvalidRequest;
#endif
        if (options.snapshot_distance <= RaftNodeOptions::kReservedLogItems ||
            !RaftNodeOptions::supportsApplyBatch(options.apply_batch))
            return Status::InvalidRequest;
        if (options.data_dir.empty() || options.cluster_id.empty() ||
            options.members.size() != 3 || options.request_timeout.count() <= 0 ||
            options.node_id == 0 || findMember(options.node_id) == nullptr ||
            findMember(options.bootstrap_node_id) == nullptr) {
            return Status::InvalidRequest;
        }
        std::set<std::uint32_t> ids;
        std::set<std::string> endpoints;
        for (const auto& member : options.members) {
            if (member.id == 0 || member.host.empty() || member.raft_port == 0 ||
                member.raft_port > 65535U || !ids.insert(member.id).second ||
                !endpoints.insert(endpoint(member)).second) {
                return Status::InvalidRequest;
            }
        }
        return Status::Ok;
    }

    Status initialize(bool checkpoint_only = false) {
        const auto status = validate();
        if (status != Status::Ok) {
            return status;
        }
        const auto* self = findMember(options.node_id);
        auto fail_stop = [this] {
            fatal.store(true, std::memory_order_release);
            std::_Exit(EXIT_FAILURE);
        };
        state_manager = nuraft::cs_new<StateManager>(
            static_cast<std::int32_t>(options.node_id), endpoint(*self), nullptr,
            [fail_stop](int) { fail_stop(); });
        if (!state_manager->open(options)) return Status::Corruption;
        SnapshotStore snapshots(options.data_dir, options.cluster_id, options.node_id, machine);
        // 恢复期间节点目录由本进程独占。先固定快照代，待 WAL 和配置验证通过再交给网络线程。
        std::unique_ptr<SnapshotStream> startup_sender;
        const auto latest = checkpoint_only ? snapshots.loadLatest()
                                            : SnapshotStream::restore(snapshots, startup_sender);
        if (latest.status() != Status::Ok && latest.status() != Status::NotFound) {
            std::cerr << "snapshot validation failed at " << options.data_dir
                      << "/snapshots, status=" << static_cast<int>(latest.status()) << '\n';
            return latest.status();
        }
        SnapshotBoundary applied;
        const auto installed = SnapshotInstall::active(state_manager->metadata(), options);
        if (installed.status() == Status::Ok) {
            const auto& base = installed.value();
            if (latest.status() != Status::Ok || latest.value().index < base.index() ||
                base.index() > machine.appliedIndex()) return Status::Corruption;
            applied = {base.index(), base.term(), base.config_index(), base.config(), {}};
            std::memcpy(applied.prefix.data(), base.prefix().data(), applied.prefix.size());
            if (latest.value().index == base.index() &&
                (latest.value().term != base.term() || latest.value().prefix != applied.prefix ||
                 latest.value().config_index != base.config_index() ||
                 latest.value().config != base.config())) return Status::Corruption;
        } else if (installed.status() != Status::NotFound) return installed.status();
        const auto installed_index = applied.index;
        SnapshotBoundary base;
        SegmentedWal::Options storage;
#ifdef STATEKV_TEST_SMALL_SEGMENTS
        storage.segment_size = 1024;
#endif
        storage.directory = options.data_dir + "/raft_wal";
        storage.cluster_id = options.cluster_id;
        storage.node_id = options.node_id;
        storage.protected_index = std::max<Index>(
            machine.appliedIndex(), state_manager->load_config()->get_log_idx());
        storage.verify_base = [this, &base, &applied, &latest, installed_index](Index index, Term term) {
            if (index < installed_index || (index && (latest.status() != Status::Ok ||
                index > latest.value().index))) return false;
            auto loaded = loadLogBoundary(state_manager->metadata(), index, term);
            if (loaded.status() != Status::Ok) return false;
            base = applied = std::move(loaded).value();
            return !index || index < latest.value().index ||
                (index == installed_index && term == latest.value().term &&
                 base.prefix == latest.value().prefix);
        };
        storage.verify_record = [this, &latest, &applied](
            Index index, Term term, std::uint16_t type, const std::string& bytes) {
            if (index > machine.appliedIndex()) return true;
            if (!advanceBoundary(applied, index, term, type, bytes)) return false;
            // 在 S 处比较当时的配置。之后的已提交配置可以不同。
            if (latest.status() == Status::Ok && index == latest.value().index) {
                const auto& saved = latest.value();
                if (saved.term != term || saved.prefix != applied.prefix ||
                    saved.config_index != applied.config_index || saved.config != applied.config)
                    return false;
            }
            return index != machine.appliedIndex() || applied.prefix == machine.appliedPrefix();
        };
        storage.on_failure = fail_stop;
        auto opened = SegmentedWal::open(std::move(storage));
        if (opened.status() != Status::Ok) return opened.status();
        const auto base_index = base.index;
        const auto boundary = opened.value()->termAt(base_index);
        if (opened.value()->startIndex() != base_index + 1 || boundary.status() != Status::Ok ||
            boundary.value() != base.term || applied.index != machine.appliedIndex() ||
            applied.prefix != machine.appliedPrefix()) return Status::Corruption;
        auto install = std::make_shared<OnlineInstall>(options, machine, state_manager);
        DiskLogStore::PrepareInstall prepare = [install](Index index) {
            return install->prepare(index);
        };
        log_store = nuraft::cs_new<DiskLogStore>(std::move(opened).value(), fail_stop, prepare,
            [install](const SegmentedWal& wal, Index through) { return install->compact(wal, through); },
            options.follower_batch);
        if (!options.fresh &&
            log_store->last_entry()->get_term() > state_manager->read_state()->get_term())
            return Status::Corruption;
        if (!options.fresh && (!base_index || state_manager->load_config()->get_log_idx() > base_index)) {
            // 快照后的配置必须仍有逐字节一致的 WAL 条目。
            const auto config = state_manager->load_config();
            const auto entry = log_store->entry_at(config->get_log_idx());
            const auto bytes = config->serialize();
            if (!entry || entry->get_val_type() != nuraft::conf ||
                entry->get_buf().size() != bytes->size() ||
                std::memcmp(entry->get_buf().data_begin(), bytes->data_begin(), bytes->size()) != 0) {
                return Status::Corruption;
            }
        }
        if (base_index && state_manager->load_config()->get_log_idx() <= base_index &&
            (state_manager->load_config()->get_log_idx() != base.config_index ||
             base.config != bytesOf(state_manager->load_config()->serialize())))
            return Status::Corruption;
        if (checkpoint_only) return snapshots.publish(applied);
        state_manager->attach(log_store);
        state_machine = nuraft::cs_new<StateMachineBridge>(machine, fatal, log_store, install);
        if (latest.status() == Status::Ok) {
            const auto& saved = latest.value();
            const auto local_config = state_manager->load_config();
            const auto encoded = local_config->serialize();
            constexpr auto header = sizeof(nuraft::ulong) * 2;
            if (saved.config.size() != encoded->size() || saved.config.size() <= header ||
                std::memcmp(saved.config.data() + header, encoded->data_begin() + header,
                            encoded->size() - header) != 0 ||
                saved.term > state_manager->read_state()->get_term()) return Status::Corruption;
            auto original = nuraft::buffer::alloc(saved.config.size());
            std::memcpy(original->data_begin(), saved.config.data(), saved.config.size());
            auto snap_config = nuraft::cluster_config::deserialize(*original);
            if (snap_config->get_log_idx() != saved.config_index) return Status::Corruption;
            const auto confirmed = startup_sender->confirmCurrent(snapshots);
            if (confirmed != Status::Ok) return confirmed;
            const auto active_work = installed.status() == Status::Ok
                ? installed.value().generation() : std::string{};
            state_machine->restoreWork(active_work, startup_sender->generation());
            if (snapshots.collectOnStartup(startup_sender->generation(), active_work) != Status::Ok)
                std::cerr << "deferred cleanup of retired snapshot generations" << std::endl;
            state_machine->setSnapshot(nuraft::cs_new<nuraft::snapshot>(
                saved.index, saved.term, snap_config), std::move(startup_sender));
        }
        launcher = std::make_unique<nuraft::raft_launcher>();

        nuraft::asio_service::options asio_options;
        asio_options.thread_pool_size_ = 2;
        nuraft::raft_params params;
        params.return_method_ = nuraft::raft_params::async_handler;
        params.parallel_log_appending_ = false;
        // 追赶时 NuRaft 默认可发 100 条，超过 WAL 合批上限会使整批退回逐条刷盘。
        if (options.follower_batch) params.with_max_append_size(SegmentedWal::kGroupEntries);
        params.snapshot_distance_ = options.snapshot_distance;
        params.reserved_log_items_ = RaftNodeOptions::kReservedLogItems;
        bool batch = options.group_commit;
        bool shared = batch;
#ifdef STATEKV_TEST_SMALL_SEGMENTS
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
#endif
        // 在 launcher 启动回调前发布队列。共享批必须与配置追加在主锁下串行。
        proposals = std::make_shared<ProposalQueue>(options.service_options, options.request_timeout,
                                                    options.read_index);
#ifdef STATEKV_BATCH_APPLY
        state_machine->limit = options.apply_batch;
#endif
        if (batch) state_machine->batch_queue = proposals;
        if (shared || options.single_mutex) params.locking_method_type_ = nuraft::raft_params::single_mutex;
        install->reserved = params.reserved_log_items_;
        params.use_new_joiner_type_ = true;
        nuraft::raft_server::init_options init_options;
        init_options.raft_callback_ = [install](auto type, auto* param) {
            return install->event(type, param);
        };
        init_options.skip_initial_election_timeout_ =
            options.fresh && options.node_id != options.bootstrap_node_id;

        raft = launcher->init(state_machine, state_manager, nullptr,
                              static_cast<int>(self->raft_port), asio_options, params,
                              init_options);
        if (!raft) {
            return Status::Unavailable;
        }
        install->attach(raft);
        worker = std::thread([this] { run(); });
#ifdef STATEKV_BATCH_APPLY
        if (options.read_index) read_worker = std::thread([this] { runReads(); });
#endif
        return Status::Ok;
    }

    bool memberNormal(std::uint32_t id) const {
        const auto config = raft->get_srv_config(static_cast<std::int32_t>(id));
        return config && !config->is_new_joiner();
    }

    bool ready() const {
        if (!raft || !raft->is_initialized()) {
            return false;
        }
        std::vector<nuraft::ptr<nuraft::srv_config>> configs;
        raft->get_srv_config_all(configs);
        if (configs.size() != options.members.size()) {
            return false;
        }
        for (const auto& member : options.members) {
            if (!memberNormal(member.id)) {
                return false;
            }
        }
        return true;
    }

    Status establish(std::chrono::milliseconds timeout) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        if (options.fresh && options.node_id == options.bootstrap_node_id) {
            while (!(raft && raft->is_initialized() && raft->is_leader())) {
                if (fatal.load(std::memory_order_acquire)) {
                    return Status::Unavailable;
                }
                if (std::chrono::steady_clock::now() >= deadline) {
                    return Status::Timeout;
                }
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
            }
            for (const auto& member : options.members) {
                if (member.id == options.node_id) {
                    continue;
                }
                auto next_add = std::chrono::steady_clock::now();
                while (!memberNormal(member.id)) {
                    if (fatal.load(std::memory_order_acquire)) {
                        return Status::Unavailable;
                    }
                    const auto now = std::chrono::steady_clock::now();
                    if (now >= deadline) {
                        return Status::Timeout;
                    }
                    const auto current = raft->get_srv_config(
                        static_cast<std::int32_t>(member.id));
                    if (!current && now >= next_add) {
                        const nuraft::srv_config adding(
                            static_cast<std::int32_t>(member.id), endpoint(member));
                        const auto result = raft->add_srv(adding);
                        next_add = now + std::chrono::milliseconds(
                                              result && result->get_accepted() ? 200 : 50);
                    }
                    std::this_thread::sleep_for(std::chrono::milliseconds(20));
                }
            }
        }
        while (!ready()) {
            if (fatal.load(std::memory_order_acquire)) {
                return Status::Unavailable;
            }
            if (std::chrono::steady_clock::now() >= deadline) {
                return Status::Timeout;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
        return Status::Ok;
    }

    SubmitOutcome trySubmit(std::string command, CommandService::Completion completion) {
        bool read = false;
#ifdef STATEKV_BATCH_APPLY
        if (options.read_index) {
            v4::Command decoded;
            read = decoded.ParseFromString(command) && decoded.format_version() == kCommandFormatVersion &&
                   decoded.op() == v4::Command::OP_GET && !decoded.key().empty() &&
                   decoded.key().size() <= kMaxKeyBytes && decoded.value().empty() &&
                   decoded.client_id().empty() && !decoded.request_id() &&
                   !decoded.expected_revision();
        }
#endif
        std::lock_guard<std::mutex> lock(submit_mutex);
        if (closing || fatal.load(std::memory_order_acquire) || !raft) {
            return SubmitOutcome{Status::Unavailable, 0};
        }
        if (!raft->is_leader()) {
            const auto leader = raft->get_leader();
            return SubmitOutcome{Status::NotLeader,
                                 leader > 0 ? static_cast<std::uint32_t>(leader) : 0};
        }
        const auto status = proposals->submit(std::move(command), std::move(completion), read);
#ifdef STATEKV_TEST_SMALL_SEGMENTS
        if ((state_machine->batch_queue || options.read_index) &&
            status == Status::Ok)
            std::fprintf(stderr, "probe_enqueued\n");
#endif
        return {status, 0};
    }

    static ApplyResult resultFromCommandResult(
        nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>& result,
        nuraft::ptr<std::exception>& error) {
        if (error || !result.get_accepted() ||
            result.get_result_code() != nuraft::cmd_result_code::OK) {
            return ApplyResult{statusFromResultCode(result.get_result_code()), {}, 0, 0};
        }
        const auto& response = result.get();
        if (!response) {
            return ApplyResult{Status::Unavailable, {}, 0, 0};
        }
        ApplyResult decoded;
        if (!decodeApplyResult(*response, decoded)) {
            return ApplyResult{Status::Unavailable, {}, 0, 0};
        }
        return decoded;
    }

    void propose(ProposalQueue::Item& item) {
        auto buffer = nuraft::buffer::alloc(sizeof(std::uint32_t) + item.command.size());
        if (!buffer) {
            proposals->finish(item.id, ApplyResult{Status::Unavailable, {}, 0, 0});
            return;
        }
        nuraft::buffer_serializer serializer(buffer);
        serializer.put_str(item.command);

        trace::proposal(item.id);
        const auto result = raft->append_entries({buffer});
        trace::proposal(0);
        if (!result) {
            proposals->finish(item.id, ApplyResult{Status::Unavailable, {}, 0, 0});
            return;
        }
        if (!result->get_accepted()) {
            proposals->finish(item.id,
                ApplyResult{statusFromResultCode(result->get_result_code()), {}, 0, 0});
            return;
        }
        if (statekv_count_proposal) statekv_count_proposal(1);
        // when_ready 可能内联执行；只持有独立请求表，不捕获节点裸指针。
        result->when_ready(
            [table = proposals, id = item.id](
                nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>& response,
                nuraft::ptr<std::exception>& error) {
                table->finish(id, resultFromCommandResult(response, error));
            });
    }

#if defined(STATEKV_TEST_SMALL_SEGMENTS) && defined(STATEKV_BATCH_APPLY)
    bool tryReadIndexProbe(const ProposalQueue::Item& item) {
        if (!readIndexProbeEnabled()) return false;
        v4::Command command;
        if (!command.ParseFromString(item.command) || command.op() != v4::Command::OP_GET ||
            command.key() != "read-index-test") return false;
        const auto round = raft->start_read_index();
        using Phase = nuraft::raft_server::read_index_status;
        Phase last = Phase::invalid;
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(900);
        while (round && std::chrono::steady_clock::now() < deadline) {
            nuraft::ulong index = 0;
            const auto phase = raft->check_read_index(round, index);
            if (phase == Phase::ready) {
                auto consumed = index;
                if (raft->check_read_index(round, consumed) != Phase::invalid || consumed)
                    throw std::logic_error("read index round was reusable");
                proposals->finish(item.id, {Status::Ok, "read-index-test", index, 0});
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
        proposals->finish(item.id, {round ? Status::Timeout : Status::Unavailable, {}, 0, 0});
        return true;
    }
#endif

#ifdef STATEKV_BATCH_APPLY
    void readIndexBatch(const ProposalQueue::Item& first,
                        const std::vector<ProposalQueue::Item>& extra) {
        using Result = StatusOr<KVStateMachine::AppliedRead>;
        using Clock = std::chrono::steady_clock;
        std::vector<ProposalQueue::Attempt> ids;
        std::vector<std::string> keys;
        ids.reserve(1 + extra.size());
        keys.reserve(1 + extra.size());
        const auto add = [&](const ProposalQueue::Item& item) {
            v4::Command read;
            if (!read.ParseFromString(item.command)) throw std::logic_error("invalid indexed read");
            ids.push_back(item.id);
            keys.push_back(std::move(*read.mutable_key()));
        };
        add(first);
        for (const auto& item : extra) add(item);
        const auto deadline = (extra.empty() ? first : extra.back()).deadline;
        const auto term = raft->get_term();
        auto deliver = std::make_shared<std::promise<Result>>();
        auto result = deliver->get_future();
        const auto read = [bridge = std::weak_ptr<StateMachineBridge>(state_machine),
                           deliver, keys = std::make_shared<const std::vector<std::string>>(std::move(keys))](Index index) {
            const auto owner = bridge.lock();
            deliver->set_value(owner ? owner->readAt(index, *keys) : Result(Status::Unavailable));
        };
        nuraft::ptr<const nuraft::raft_server::read_index_round> round;
        while (!read_stopping.load() && !fatal.load() && Clock::now() < deadline) {
            if (!raft->is_leader() || raft->get_term() != term) {
                proposals->finishBatch(ids, Status::NotLeader);
                return;
            }
            if (!round) {
                round = raft->start_read_index(read);
                if (!round) {
                    // A newly elected leader may still need to commit its current-term entry.
                    std::this_thread::sleep_for(std::chrono::milliseconds(2));
                    continue;
                }
#ifdef STATEKV_TEST_SMALL_SEGMENTS
                if (readIndexProbeEnabled()) std::fprintf(stderr, "read_index_rpc count=%zu\n", ids.size());
#endif
            }
            // Wake on delivery. The bounded wait also notices stepdown and shutdown.
            if (result.wait_until(std::min(deadline, Clock::now() + std::chrono::milliseconds(10))) !=
                std::future_status::ready) continue;
            auto view = result.get();
            if (read_stopping.load() || fatal.load()) {
                proposals->finishBatch(ids, Status::Unavailable);
            } else if (!raft->is_leader() || raft->get_term() != term) {
                proposals->finishBatch(ids, Status::NotLeader);
            } else if (view.status() != Status::Ok) {
                proposals->finishBatch(ids, view.status());
            } else {
                const auto& values = view.value().results;
                if (values.size() != ids.size()) throw std::logic_error("read result count mismatch");
                for (std::size_t i = 0; i < ids.size(); ++i) proposals->finish(ids[i], values[i]);
            }
            return;
        }
        proposals->finishBatch(ids, read_stopping.load() || fatal.load() ? Status::Unavailable
                                                                        : Status::Timeout);
    }

    void runReads() {
        ProposalQueue::Item first;
        std::vector<ProposalQueue::Item> extra;
        while (proposals->takeReads(first, extra)) {
            try {
                readIndexBatch(first, extra);
            } catch (const std::exception&) {
                fatal.store(true, std::memory_order_release);
                proposals->finish(first.id, {Status::Unavailable, {}, 0, 0});
                for (const auto& item : extra) proposals->finish(item.id, {Status::Unavailable, {}, 0, 0});
                return;
            }
        }
    }
#endif

    void run() {
        ProposalQueue::Item item;
        std::vector<ProposalQueue::Item> extra;
        auto* batch = state_machine->batch_queue ? &extra : nullptr;
#ifdef STATEKV_TEST_SMALL_SEGMENTS
        batch = nullptr;  // 故障探针在取首条后控制取批时机。
#endif
        while (proposals->take(item, batch)) {
            if (fatal.load(std::memory_order_acquire)) {
                proposals->finish(item.id, {Status::Unavailable, {}, 0, 0});
                for (const auto& next : extra)
                    proposals->finish(next.id, {Status::Unavailable, {}, 0, 0});
                continue;
            }
            try {
#if defined(STATEKV_TEST_SMALL_SEGMENTS) && defined(STATEKV_BATCH_APPLY)
                if (tryReadIndexProbe(item)) continue;
#endif
                if (state_machine->batch_queue && tryGroupProposal(*raft, proposals, item, extra)) continue;
                propose(item);
            } catch (const std::exception&) {
                fatal.store(true, std::memory_order_release);
                proposals->finish(item.id, {Status::Unavailable, {}, 0, 0});
                for (const auto& next : extra)
                    proposals->finish(next.id, {Status::Unavailable, {}, 0, 0});
                return;
            }
        }
    }

    void stop() {
        {
            std::lock_guard<std::mutex> lock(stop_mutex);
            if (stopped) {
                return;
            }
            stopped = true;
        }

        {
            std::lock_guard<std::mutex> lock(submit_mutex);
            closing = true;
        }
#ifdef STATEKV_BATCH_APPLY
        read_stopping.store(true);
#endif
        if (proposals) {
            proposals->close();
        }
#ifdef STATEKV_BATCH_APPLY
        if (read_worker.joinable()) read_worker.join();
#endif
        if (worker.joinable()) {
            worker.join();
        }
        if (state_machine) state_machine->stopSnapshots();
        if (launcher && raft && !launcher->shutdown()) {
            // 回调线程尚未退出时不能释放状态机。
            std::terminate();
        }
#ifdef STATEKV_BATCH_APPLY
        // 汇总输出避免逐 RPC 日志影响追赶性能。
        if (options.follower_batch && log_store && raft) {
            const auto stats = log_store->followerStats();
            std::cerr << "raft_follower node=" << options.node_id << " batches=" << stats.batches
                      << " records=" << stats.records << " max_entries=" << stats.max_entries
                      << " over_count=" << stats.over_count << " over_bytes=" << stats.over_bytes
                      << " invalid=" << stats.invalid << " discontinuous=" << stats.discontinuous << '\n';
        }
#endif
        launcher.reset();
        raft.reset();
    }
};

RaftNode::RaftNode(FactoryKey, std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

StatusOr<std::string> RaftNode::recoverStatePath(const RaftNodeOptions& options) {
    using Path = StatusOr<std::string>;
    const auto original = options.data_dir + "/state_db";
    if (options.fresh) return Path(original);
    StateManager manager(options.node_id, "", nullptr, {});
    if (!manager.open(options, true)) return Path(Status::Corruption);
    auto& meta = manager.metadata();
    std::string intent;
    if (!meta.Get(rocksdb::ReadOptions(), "install", &intent).ok()) return Path(Status::Corruption);
    if (intent != "none") {
        SegmentedWal::Options storage;
        storage.directory = options.data_dir + "/raft_wal";
        storage.node_id = options.node_id;
        storage.cluster_id = options.cluster_id;
        storage.protected_index = manager.load_config()->get_log_idx();
        std::error_code ec;
        if (!std::filesystem::is_regular_file(storage.directory + "/MANIFEST", ec))
            return Path(Status::Corruption);
        auto wal = SegmentedWal::open(std::move(storage));
        if (wal.status() != Status::Ok) return Path(wal.status());
        const auto status = SnapshotInstall::recover(meta, options, *wal.value());
        if (status != Status::Ok) return Path(status);
    }
    auto active = SnapshotInstall::active(meta, options);
    if (active.status() == Status::NotFound) return Path(original);
    if (active.status() != Status::Ok) return Path(active.status());
    return Path(options.data_dir + "/snapshots/" + active.value().generation() + "/work");
}

RaftNode::~RaftNode() {
    if (impl_) {
        impl_->stop();
    }
}

StatusOr<std::unique_ptr<RaftNode>> RaftNode::start(RaftNodeOptions options,
                                                    KVStateMachine& machine) {
    auto impl = std::make_unique<Impl>(std::move(options), machine);
    const auto status = impl->initialize();
    if (status != Status::Ok) {
        return StatusOr<std::unique_ptr<RaftNode>>(status);
    }
    return StatusOr<std::unique_ptr<RaftNode>>(
        std::make_unique<RaftNode>(FactoryKey{}, std::move(impl)));
}

Status RaftNode::checkpointOffline(RaftNodeOptions options, KVStateMachine& machine) {
    if (options.fresh) return Status::InvalidRequest;
    Impl impl(std::move(options), machine);
    return impl.initialize(true);
}

SubmitOutcome RaftNode::trySubmit(std::string command, Completion completion) {
    return impl_->trySubmit(std::move(command), std::move(completion));
}

bool RaftNode::hasFatalError() const noexcept {
    return impl_->fatal.load(std::memory_order_acquire);
}

Status RaftNode::establish(std::chrono::milliseconds timeout) {
    return impl_->establish(timeout);
}

void RaftNode::stop() { impl_->stop(); }

}  // namespace statekv
