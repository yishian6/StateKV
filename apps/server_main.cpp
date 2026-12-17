#include <cerrno>
#include <csignal>
#include <iostream>
#include <stdexcept>
#include <pthread.h>

#include "config.h"
#include "statekv/server/node.h"

int main(int argc, char** argv) {
    if (argc != 5 || std::string(argv[1]) != "--config" || std::string(argv[3]) != "--node") {
        std::cerr << "usage: statekv-server --config FILE --node ID\n";
        return 2;
    }
    try {
        const auto cluster = statekv::app::load(argv[2]);
        statekv::server::NodeConfig config;
        config.id = statekv::app::nodeId(argv[4]);
        if (!cluster.clients.count(config.id)) {
            throw std::invalid_argument("node ID missing from config");
        }
        config.members = cluster.peers;
        config.client = cluster.clients.at(config.id);
        config.dataDir = cluster.root + "/node" + std::to_string(config.id);
        config.snapshotThreshold = cluster.snapshotEntries;

        // 在创建两个工作线程前屏蔽信号，由管理线程同步等待，正常离开作用域回收节点。
        sigset_t signals;
        sigemptyset(&signals);
        sigaddset(&signals, SIGINT);
        sigaddset(&signals, SIGTERM);
        if (pthread_sigmask(SIG_BLOCK, &signals, nullptr) != 0) {
            throw std::runtime_error("cannot block shutdown signals");
        }
        statekv::server::Node node(config);
        std::cout << "ready node=" << config.id << " client=" << node.clientEndpoint()
                  << " raft=" << config.members.at(config.id) << " data=" << config.dataDir
                  << std::endl;
        const timespec interval{0, 200000000};
        while (!node.failed()) {
            int signal = sigtimedwait(&signals, nullptr, &interval);
            if (signal == SIGTERM || signal == SIGINT) {
                return 0;
            }
            if (signal == -1 && errno != EAGAIN && errno != EINTR) {
                throw std::runtime_error("sigtimedwait failed");
            }
        }
        throw std::runtime_error("node stopped after internal failure");
    } catch (const std::exception& error) {
        std::cerr << "statekv-server: " << error.what() << '\n';
        return 1;
    }
}
