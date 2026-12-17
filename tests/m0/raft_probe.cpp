#include <chrono>
#include <future>
#include <iostream>
#include <mutex>
#include <stdexcept>
#include <thread>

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
        out.put_str(buffer_serializer(data).get_str());
        return response;
    }
};

void propose(raft_server& node, ProbeMachine& machine) {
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
}
}  // namespace

void probeRaft(int port) {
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
        propose(*node, *machine);
    } catch (...) {
        launcher.shutdown();
        throw;
    }
    if (!launcher.shutdown()) {
        throw std::runtime_error("NuRaft shutdown failed");
    }
}
