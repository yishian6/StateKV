/**
 * @file raft_node.cpp
 * @brief 实现 NuRaft 状态管理、状态机桥接、提案队列与三节点引导。
 */

#include "statekv/raft/raft_node.h"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <libnuraft/nuraft.hxx>

#include "command.pb.h"
#include "memory_log_store.h"
#include "proposal_queue.h"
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

    nuraft::ptr<nuraft::cluster_config> load_config() override {
        std::lock_guard<std::mutex> lock(mutex_);
        return config_;
    }

    void save_config(const nuraft::cluster_config& config) override {
        auto encoded = config.serialize();
        auto saved = nuraft::cluster_config::deserialize(*encoded);
        std::lock_guard<std::mutex> lock(mutex_);
        config_ = std::move(saved);
    }

    void save_state(const nuraft::srv_state& state) override {
        auto encoded = state.serialize();
        auto saved = nuraft::srv_state::deserialize(*encoded);
        std::lock_guard<std::mutex> lock(mutex_);
        state_ = std::move(saved);
    }

    nuraft::ptr<nuraft::srv_state> read_state() override {
        std::lock_guard<std::mutex> lock(mutex_);
        return state_;
    }

    nuraft::ptr<nuraft::log_store> load_log_store() override { return log_store_; }

    std::int32_t server_id() override { return id_; }

    void system_exit(const int exit_code) override {
        if (on_exit_) {
            on_exit_(exit_code);
        }
    }

private:
    std::int32_t id_;
    nuraft::ptr<nuraft::log_store> log_store_;
    nuraft::ptr<nuraft::srv_config> self_;
    nuraft::ptr<nuraft::cluster_config> config_;
    nuraft::ptr<nuraft::srv_state> state_;
    std::function<void(int)> on_exit_;
    std::mutex mutex_;
};

class StateMachineBridge final : public nuraft::state_machine {
public:
    StateMachineBridge(KVStateMachine& machine, std::atomic<bool>& fatal)
        : machine_(machine), fatal_(fatal) {}

    nuraft::ptr<nuraft::buffer> commit(const nuraft::ulong log_idx,
                                       nuraft::buffer& data) override {
        if (fatal_.load(std::memory_order_acquire)) {
            return encodeApplyResult(ApplyResult{Status::Unavailable, {}, 0, 0});
        }
        std::string command;
        try {
            nuraft::buffer_serializer serializer(data);
            command = serializer.get_str();
        } catch (...) {
            fatal_.store(true, std::memory_order_release);
            return encodeApplyResult(ApplyResult{Status::Corruption, {}, 0, 0});
        }

        auto applied = machine_.apply(static_cast<Index>(log_idx), command);
        if (applied.status() != Status::Ok) {
            fatal_.store(true, std::memory_order_release);
            return encodeApplyResult(ApplyResult{applied.status(), {}, 0, 0});
        }
        return encodeApplyResult(std::move(applied).value());
    }

    void commit_config(const nuraft::ulong log_idx,
                       nuraft::ptr<nuraft::cluster_config>&) override {
        if (fatal_.load(std::memory_order_acquire)) {
            return;
        }
        if (machine_.advanceAppliedIndex(static_cast<Index>(log_idx)) != Status::Ok) {
            fatal_.store(true, std::memory_order_release);
        }
    }

    bool apply_snapshot(nuraft::snapshot&) override { return false; }

    nuraft::ptr<nuraft::snapshot> last_snapshot() override { return nullptr; }

    nuraft::ulong last_commit_index() override {
        return static_cast<nuraft::ulong>(machine_.appliedIndex());
    }

    void create_snapshot(nuraft::snapshot&,
                         nuraft::async_result<bool>::handler_type& when_done) override {
        bool success = false;
        nuraft::ptr<std::exception> error(nullptr);
        when_done(success, error);
    }

    bool chk_create_snapshot() override { return false; }

private:
    KVStateMachine& machine_;
    std::atomic<bool>& fatal_;
};

}  // namespace

struct RaftNode::Impl {
    RaftNodeOptions options;
    KVStateMachine& machine;
    std::atomic<bool> fatal{false};
    nuraft::ptr<MemoryLogStore> log_store;
    nuraft::ptr<StateManager> state_manager;
    nuraft::ptr<StateMachineBridge> state_machine;
    std::unique_ptr<nuraft::raft_launcher> launcher;
    nuraft::ptr<nuraft::raft_server> raft;

    std::mutex submit_mutex;
    bool closing = false;
    std::thread worker;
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
        if (options.members.size() != 3 || options.request_timeout.count() <= 0 ||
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

    Status initialize() {
        const auto status = validate();
        if (status != Status::Ok) {
            return status;
        }
        const auto* self = findMember(options.node_id);
        log_store = nuraft::cs_new<MemoryLogStore>([this] {
            fatal.store(true, std::memory_order_release);
        });
        state_manager = nuraft::cs_new<StateManager>(
            static_cast<std::int32_t>(options.node_id), endpoint(*self), log_store,
            [this](int) { fatal.store(true, std::memory_order_release); });
        state_machine = nuraft::cs_new<StateMachineBridge>(machine, fatal);
        launcher = std::make_unique<nuraft::raft_launcher>();

        nuraft::asio_service::options asio_options;
        asio_options.thread_pool_size_ = 2;
        nuraft::raft_params params;
        params.return_method_ = nuraft::raft_params::async_handler;
        params.parallel_log_appending_ = false;
        params.snapshot_distance_ = 0;
        params.use_new_joiner_type_ = true;
        nuraft::raft_server::init_options init_options;
        init_options.skip_initial_election_timeout_ =
            options.node_id != options.bootstrap_node_id;

        raft = launcher->init(state_machine, state_manager, nullptr,
                              static_cast<int>(self->raft_port), asio_options, params,
                              init_options);
        if (!raft) {
            return Status::Unavailable;
        }
        proposals = std::make_shared<ProposalQueue>(options.service_options, options.request_timeout);
        worker = std::thread([this] { run(); });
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
        if (options.node_id == options.bootstrap_node_id) {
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
        std::lock_guard<std::mutex> lock(submit_mutex);
        if (closing || fatal.load(std::memory_order_acquire) || !raft) {
            return SubmitOutcome{Status::Unavailable, 0};
        }
        if (!raft->is_leader()) {
            const auto leader = raft->get_leader();
            return SubmitOutcome{Status::NotLeader,
                                 leader > 0 ? static_cast<std::uint32_t>(leader) : 0};
        }
        return {proposals->submit(std::move(command), std::move(completion)), 0};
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

        const auto result = raft->append_entries({buffer});
        if (!result) {
            proposals->finish(item.id, ApplyResult{Status::Unavailable, {}, 0, 0});
            return;
        }
        if (!result->get_accepted()) {
            proposals->finish(item.id,
                ApplyResult{statusFromResultCode(result->get_result_code()), {}, 0, 0});
            return;
        }
        // when_ready 可能内联执行；只持有独立请求表，不捕获节点裸指针。
        result->when_ready(
            [table = proposals, id = item.id](
                nuraft::cmd_result<nuraft::ptr<nuraft::buffer>>& response,
                nuraft::ptr<std::exception>& error) {
                table->finish(id, resultFromCommandResult(response, error));
            });
    }

    void run() {
        ProposalQueue::Item item;
        while (proposals->take(item)) {
            if (fatal.load(std::memory_order_acquire)) {
                proposals->finish(item.id, {Status::Unavailable, {}, 0, 0});
                continue;
            }
            try {
                propose(item);
            } catch (const std::exception&) {
                fatal.store(true, std::memory_order_release);
                proposals->finish(item.id, {Status::Unavailable, {}, 0, 0});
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
        if (proposals) {
            proposals->close();
        }
        if (worker.joinable()) {
            worker.join();
        }
        if (launcher && raft && !launcher->shutdown()) {
            // 回调线程尚未退出时不能释放状态机。
            std::terminate();
        }
        launcher.reset();
        raft.reset();
    }
};

RaftNode::RaftNode(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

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
        std::unique_ptr<RaftNode>(new RaftNode(std::move(impl))));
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
