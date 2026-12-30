/**
 * @file server_main.cpp
 * @brief M3 单进程节点入口：加载集群配置、启动 NuRaft 与 brpc、按关闭顺序退出。
 */

#include <chrono>
#include <fcntl.h>
#include <sys/file.h>
#include "statekv/common/unique_fd.h"
#include <csignal>
#include <filesystem>
#include <iostream>
#include <string>
#include <thread>
#include <charconv>
#include <string_view>
#include <utility>
#include <vector>

#include <brpc/server.h>

#include "statekv/config/cluster_config.h"
#include "statekv/kv/state_machine.h"
#include "statekv/raft/raft_node.h"
#include "statekv/rpc/brpc_service.h"

namespace {

volatile std::sig_atomic_t stop_requested = 0;

void handleSignal(int) { stop_requested = 1; }

void printUsage(const char* program) {
    std::cerr << "usage: " << program << " --config FILE --node ID [--group-commit] [--single-mutex]"
#ifdef STATEKV_BATCH_APPLY
              << " [--apply-batch 1|4|8|16] [--follower-batch] [--read-index]"
#endif
              << " [--async-snapshot] [--snapshot-distance N]"
              << " [--init | --checkpoint-only]\n";
}

}  // namespace

int main(int argc, char** argv) {
    statekv::RaftNodeOptions raft_options;
    bool initialize = false;
    bool checkpoint_only = false;
    std::size_t apply_batch = 1;
    bool follower_batch = false;
    bool read_index = false;
    bool group_commit = false;
    bool single_mutex = false;
    std::string config_path;
    std::uint32_t node_id = 0;
    for (int index = 1; index < argc; ++index) {
        const std::string argument = argv[index];
        if (argument == "--init") {
            initialize = true;
        } else if (argument == "--async-snapshot") {
            raft_options.async_snapshot = true;
        } else if (argument == "--snapshot-distance" && index + 1 < argc) {
            const std::string_view token(argv[++index]);
            const auto end = token.data() + token.size();
            const auto parsed = std::from_chars(token.data(), end, raft_options.snapshot_distance);
            if (parsed.ec != std::errc{} || parsed.ptr != end || raft_options.snapshot_distance <= 5000) {
                printUsage(argv[0]);
                return 2;
            }
        } else if (argument == "--single-mutex") {
            single_mutex = true;
#ifdef STATEKV_BATCH_APPLY
        } else if (argument == "--follower-batch") {
            follower_batch = true;
        } else if (argument == "--read-index") {
            read_index = true;
        } else if (argument == "--apply-batch" && index + 1 < argc) {
            const std::string_view token(argv[++index]);
            const auto end = token.data() + token.size();
            const auto parsed = std::from_chars(token.data(), end, apply_batch);
            if (parsed.ec != std::errc{} || parsed.ptr != end ||
                !statekv::RaftNodeOptions::supportsApplyBatch(apply_batch)) {
                printUsage(argv[0]);
                return 2;
            }
#endif
        } else if (argument == "--group-commit") {
            group_commit = true;
        } else if (argument == "--checkpoint-only") {
            checkpoint_only = true;
        } else if (argument == "--config" && index + 1 < argc) {
            config_path = argv[++index];
        } else if (argument == "--node" && index + 1 < argc) {
            const std::string_view token(argv[++index]);
            const auto end = token.data() + token.size();
            const auto parsed = std::from_chars(token.data(), end, node_id);
            if (parsed.ec != std::errc{} || parsed.ptr != end) {
                printUsage(argv[0]);
                return 2;
            }
        } else {
            printUsage(argv[0]);
            return 2;
        }
    }
    if (config_path.empty() || node_id == 0 || (initialize && checkpoint_only)) {
        printUsage(argv[0]);
        return 2;
    }

    auto loaded = statekv::loadClusterConfig(config_path);
    if (loaded.status() != statekv::Status::Ok) {
        std::cerr << "failed to load cluster config\n";
        return 1;
    }
    const auto config = std::move(loaded).value();
    const auto* node = config.findNode(node_id);
    if (node == nullptr) {
        std::cerr << "node id is not present in cluster config\n";
        return 1;
    }

    std::error_code error;
    namespace fs = std::filesystem;
    const fs::path root(node->data_dir);
    if (initialize) fs::create_directories(root, error);
    statekv::UniqueFd lock(::open(root.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC));
    if (error || !lock || ::flock(lock.get(), LOCK_EX | LOCK_NB) != 0) {
        std::cerr << "cannot lock node directory\n";
        return 1;
    }
    const bool fresh = fs::is_empty(root, error);
    if (error || fresh != initialize) {
        std::cerr << "only use --init for a new node with an empty directory\n";
        return 1;
    }
    const auto state_db_path = root / "state_db";
    if (!fresh && (!fs::is_regular_file(state_db_path / "CURRENT", error) ||
                   !fs::is_regular_file(root / "raft_meta/CURRENT", error) ||
                   !fs::is_regular_file(root / "raft_wal/MANIFEST", error))) {
        std::cerr << "incomplete node storage, refusing initialization\n";
        return 1;
    }
    raft_options.fresh = fresh;
    raft_options.apply_batch = apply_batch;
    raft_options.group_commit = group_commit;
    raft_options.follower_batch = follower_batch;
    raft_options.read_index = read_index;
    raft_options.single_mutex = single_mutex;
    raft_options.data_dir = root.string();
    raft_options.cluster_id = config.cluster_id;
    raft_options.node_id = node_id;
    raft_options.bootstrap_node_id = config.bootstrap_node_id;
    for (const auto& member : config.nodes) {
        raft_options.members.push_back(
            statekv::RaftMember{member.id, member.host, member.raft_port});
    }

    const auto selected = statekv::RaftNode::recoverStatePath(raft_options);
    if (selected.status() != statekv::Status::Ok) {
        std::cerr << "failed to recover raft_meta or snapshot installation\n";
        return 1;
    }
    statekv::KVStateMachine::Options state_options;
    state_options.db_path = selected.value();
    state_options.cluster_id = config.cluster_id;
    state_options.node_id = node_id;
    state_options.require_existing = !fresh;
    auto opened = statekv::KVStateMachine::open(std::move(state_options));
    if (opened.status() != statekv::Status::Ok) {
        std::cerr << "failed to open state_db (check identity, format v3 and storage)\n";
        return 1;
    }
    auto machine = std::move(opened).value();
    if (checkpoint_only) {
        const auto result = statekv::RaftNode::checkpointOffline(std::move(raft_options), *machine);
        if (result != statekv::Status::Ok) {
            std::cerr << "checkpoint failed, status=" << static_cast<int>(result) << '\n';
            return 1;
        }
        std::cout << "published checkpoint index=" << machine->appliedIndex() << '\n';
        return 0;
    }
    auto started = statekv::RaftNode::start(std::move(raft_options), *machine);
    if (started.status() != statekv::Status::Ok) {
        std::cerr << "failed to start NuRaft node\n";
        return 1;
    }
    auto raft_node = std::move(started).value();
    const auto established = raft_node->establish(std::chrono::seconds(30));
    if (established != statekv::Status::Ok) {
        std::cerr << "cluster did not become ready\n";
        return 1;
    }

    statekv::BrpcKvService service(*raft_node);
    brpc::Server server;
    brpc::ServerOptions server_options;
    server_options.has_builtin_services = false;
    if (server.AddService(&service, brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
        std::cerr << "failed to add brpc service\n";
        return 1;
    }
    const std::string listen_address = node->host + ":" + std::to_string(node->client_port);
    if (server.Start(listen_address.c_str(), &server_options) != 0) {
        std::cerr << "failed to start brpc server\n";
        return 1;
    }

    std::signal(SIGINT, handleSignal);
    std::signal(SIGTERM, handleSignal);
    std::cout << "statekv-server node=" << node_id << " ready on " << listen_address << std::endl;

    while (!stop_requested && !raft_node->hasFatalError()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    const bool failed = raft_node->hasFatalError();

    const int stopped = server.Stop(0);
    raft_node->stop();
    const int joined = server.Join();
    raft_node.reset();
    machine.reset();
    return (failed || stopped != 0 || joined != 0) ? 1 : 0;
}
