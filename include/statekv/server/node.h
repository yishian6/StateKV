#pragma once

#include <chrono>
#include <map>
#include <memory>
#include <string>
#include <boost/asio/ip/tcp.hpp>
#include "statekv/common/types.h"

namespace statekv::server {

using Endpoint = boost::asio::ip::tcp::endpoint;

struct NodeConfig {
    NodeId id = 0;
    std::map<NodeId, Endpoint> members;  // 含自身的三个 Raft 监听端点。
    Endpoint client;
    std::string dataDir;
    std::size_t clientQueue = 128;
    std::size_t maxPending = 128;
    std::size_t maxUncommitted = 128;
    std::size_t snapshotThreshold = 1024;
    std::chrono::milliseconds timeout{1500};
};

// 构造时绑定端口并等待恢复结果，失败抛异常。管理线程销毁时停止并回收双线程。
class Node {
public:
    explicit Node(NodeConfig config);
    ~Node();
    Node(const Node&) = delete;
    Node& operator=(const Node&) = delete;
    Endpoint clientEndpoint() const;
    bool failed() const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace statekv::server
