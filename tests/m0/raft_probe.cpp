#include <chrono>
#include <future>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>
#include <utility>

#include <libnuraft/nuraft.hxx>
#include "echo_state_machine.hxx"
#include "in_memory_state_mgr.hxx"

namespace {
using namespace nuraft;

void trace(const char* event, nuraft::ulong index) {
    static std::mutex output;
    std::lock_guard<std::mutex> lock(output);
    std::cout << event << " index=" << index << " thread=" << std::this_thread::get_id() << std::endl;
}

class Log final : public inmem_log_store {
public:
    nuraft::ulong append(ptr<log_entry>& entry) override {
        auto index = inmem_log_store::append(entry);
        trace("append", index);
        return index;
    }
    void end_of_append_batch(nuraft::ulong first, nuraft::ulong count) override {
        trace("batch end", first + count - 1);
    }
    bool flush() override {
        trace("flush", next_slot() - 1);
        return inmem_log_store::flush();
    }
    bool compact(nuraft::ulong index) override {
        trace("compact through", index);
        return inmem_log_store::compact(index);
    }
};

class Manager final : public inmem_state_mgr {
public:
    using inmem_state_mgr::inmem_state_mgr;
    ptr<log_store> load_log_store() override { return log_; }
private:
    ptr<Log> log_ = cs_new<Log>();
};

class ProbeMachine final : public echo_state_machine {
public:
    void commit_config(nuraft::ulong index, ptr<cluster_config>& config) override {
        echo_state_machine::commit_config(index, config);
        trace("config", index);
    }
    void create_snapshot(snapshot& snap, async_result<bool>::handler_type& done) override {
        trace("snapshot", snap.get_last_log_idx());
        echo_state_machine::create_snapshot(snap, done);
    }
    ptr<buffer> commit(nuraft::ulong index, buffer& data) override {
        trace("apply", index);
        echo_state_machine::commit(index, data);
        auto response = buffer::alloc(sizeof(uint64_t) + data.size());
        buffer_serializer out(response);
        out.put_u64(index);
        const auto value = buffer_serializer(data).get_str();
        out.put_str(value);
        std::lock_guard<std::mutex> lock(mutex_);
        applied_.emplace_back(index, value);
        return response;
    }
    auto applied() {
        std::lock_guard<std::mutex> lock(mutex_);
        return applied_;
    }
private:
    std::mutex mutex_;
    std::vector<std::pair<nuraft::ulong, std::string>> applied_;
};

// NuRaft 在调用用户回调后仍会 notify_all，结果对象保留到节点关闭。
using PendingResults = std::vector<ptr<cmd_result<ptr<buffer>>>>;

void probeBatch(raft_server& node, ProbeMachine& machine, nuraft::ulong previous,
                PendingResults& pending) {
    using namespace std::chrono_literals;
    const std::vector<std::string> values{"first", "middle", "last"};
    std::vector<ptr<buffer>> logs;
    for (const auto& value : values) {
        auto data = buffer::alloc(sizeof(uint32_t) + value.size());
        buffer_serializer(data).put_str(value);
        logs.push_back(data);
    }

    // 预提交只建立位置映射，业务结果必须从实际 apply 获取。
    const auto term = node.get_term();
    raft_server::req_ext_params params;
    auto positions = std::make_shared<std::vector<std::pair<nuraft::ulong, nuraft::ulong>>>();
    params.after_precommit_ = [positions](const raft_server::req_ext_cb_params& event) {
        positions->emplace_back(event.log_idx, event.log_term);
    };
    params.expected_term_ = term + 1;
    auto rejected = node.append_entries_ext(logs, params);
    if (!rejected || rejected->get_accepted() || !positions->empty()) {
        throw std::runtime_error("wrong-term batch reached precommit");
    }
    params.expected_term_ = term;
    auto result = node.append_entries_ext(logs, params);
    if (!result || !result->get_accepted() || positions->size() != values.size()) {
        throw std::runtime_error("batch precommit mismatch");
    }
    pending.push_back(result);
    auto completion = std::make_shared<std::promise<ptr<buffer>>>();
    auto ready = completion->get_future();
    result->when_ready([completion](ptr<buffer>& response, ptr<std::exception>& error) {
        completion->set_value(error ? nullptr : response);
    });
    if (ready.wait_for(5s) != std::future_status::ready)
        throw std::runtime_error("batch completion timed out");
    auto response = ready.get();
    if (!response || result->get_result_code() != cmd_result_code::OK)
        throw std::runtime_error("batch completion failed");
    const auto applied = machine.applied();
    if (applied.size() != values.size() + 1)
        throw std::runtime_error("unexpected apply count");
    for (std::size_t i = 0; i < values.size(); ++i) {
        const auto index = previous + i + 1;
        if (positions->at(i) != std::make_pair(index, term) ||
            applied[i + 1] != std::make_pair(index, values[i]))
            throw std::runtime_error("batch mapping mismatch");
    }
    buffer_serializer reply(response);
    if (reply.get_u64() != previous + values.size() || reply.get_str() != values.back())
        throw std::runtime_error("expected only the last apply result");
    trace("verified batch tail", previous + values.size());
}

void propose(raft_server& node, ProbeMachine& machine, PendingResults& pending) {
    using namespace std::chrono_literals;
    const auto deadline = std::chrono::steady_clock::now() + 6s;
    while (!node.is_initialized() || !node.is_leader()) {
        if (std::chrono::steady_clock::now() >= deadline) {
            throw std::runtime_error("single-node election timed out");
        }
        std::this_thread::sleep_for(10ms);
    }
    const std::string value = "m0";
    auto entry = buffer::alloc(sizeof(uint32_t) + value.size());
    buffer_serializer(entry).put_str(value);
    trace("propose", 0);
    auto result = node.append_entries({entry});
    if (!result || !result->get_accepted()) {
        throw std::runtime_error("proposal rejected");
    }
    pending.push_back(result);
    auto completion = std::make_shared<std::promise<bool>>();
    auto ready = completion->get_future();
    result->when_ready([completion](ptr<buffer>& response, ptr<std::exception>& error) {
        trace("completion", 0);
        completion->set_value(!error && response);
    });
    if (ready.wait_for(5s) != std::future_status::ready || !ready.get()) {
        throw std::runtime_error("proposal completion failed");
    }
    if (result->get_result_code() != cmd_result_code::OK ||
        !result->get()) {
        throw std::runtime_error("proposal failed");
    }
    buffer_serializer reply(result->get());
    const auto index = reply.get_u64();
    if (!index || index != machine.last_commit_index() || reply.get_str() != value) {
        throw std::runtime_error("commit result mismatch");
    }
    trace("verified", index);
    while (node.get_committed_log_idx() < index && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(1ms);
    }
    if (node.create_snapshot() != index || !machine.last_snapshot() ||
        machine.last_snapshot()->get_last_log_idx() != index) {
        throw std::runtime_error("snapshot index mismatch");
    }
    probeBatch(node, machine, index, pending);
}
}  // namespace

void probeRaft(int port) {
    PendingResults pending;
    nuraft::raft_launcher launcher;
    nuraft::asio_service::options asio;
    asio.thread_pool_size_ = 2;
    nuraft::raft_params params;
    params.parallel_log_appending_ = false;
    params.return_method_ = nuraft::raft_params::async_handler;
    params.reserved_log_items_ = 0;
    auto machine = nuraft::cs_new<ProbeMachine>();
    auto manager = nuraft::cs_new<Manager>(1, "127.0.0.1:" + std::to_string(port));
    auto node = launcher.init(machine, manager, nullptr, port, asio, params);
    if (!node) {
        throw std::runtime_error("NuRaft initialization failed");
    }
    try {
        propose(*node, *machine, pending);
    } catch (...) {
        launcher.shutdown();
        throw;
    }
    if (!launcher.shutdown()) {
        throw std::runtime_error("NuRaft shutdown failed");
    }
}
