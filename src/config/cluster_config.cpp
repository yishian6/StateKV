/**
 * @file cluster_config.cpp
 * @brief 实现集群文本配置读取、基础校验与相对目录解析。
 */

#include "statekv/config/cluster_config.h"

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <limits>
#include <set>
#include <string>
#include <utility>

#include <google/protobuf/text_format.h>

#include "config.pb.h"

namespace statekv {
namespace {

bool validPort(std::uint32_t port) { return port > 0 && port <= 65535U; }

std::string endpointKey(const std::string& host, std::uint32_t port) {
    return host + ":" + std::to_string(port);
}

}  // namespace

const NodeConfig* ClusterConfig::findNode(std::uint32_t id) const noexcept {
    for (const auto& node : nodes) {
        if (node.id == id) {
            return &node;
        }
    }
    return nullptr;
}

StatusOr<ClusterConfig> loadClusterConfig(const std::string& path) {
    std::ifstream input(path, std::ios::binary);
    if (!input) {
        return StatusOr<ClusterConfig>(Status::Unavailable);
    }
    const std::string text((std::istreambuf_iterator<char>(input)),
                           std::istreambuf_iterator<char>());
    if (input.bad()) {
        return StatusOr<ClusterConfig>(Status::Unavailable);
    }

    statekv::v4::ClusterConfig parsed;
    if (!google::protobuf::TextFormat::ParseFromString(text, &parsed) ||
        parsed.cluster_id().empty() || parsed.nodes_size() != static_cast<int>(kClusterNodeCount)) {
        return StatusOr<ClusterConfig>(Status::InvalidRequest);
    }

    ClusterConfig config;
    config.cluster_id = parsed.cluster_id();
    config.bootstrap_node_id = parsed.bootstrap_node_id();

    const auto base_dir = std::filesystem::path(path).parent_path();
    std::set<std::uint32_t> ids;
    std::set<std::string> endpoints;
    for (const auto& node : parsed.nodes()) {
        if (node.id() == 0 || node.id() > static_cast<std::uint32_t>(std::numeric_limits<int32_t>::max()) ||
            node.host().empty() || !validPort(node.client_port()) || !validPort(node.raft_port()) ||
            node.data_dir().empty() || !ids.insert(node.id()).second ||
            !endpoints.insert(endpointKey(node.host(), node.client_port())).second ||
            !endpoints.insert(endpointKey(node.host(), node.raft_port())).second) {
            return StatusOr<ClusterConfig>(Status::InvalidRequest);
        }
        // 绝对路径会替换左侧目录，相对路径以配置文件所在目录为基准。
        const auto path = (base_dir / node.data_dir()).lexically_normal();
        config.nodes.push_back({node.id(), node.host(), node.client_port(), node.raft_port(),
                                path.string()});
    }

    if (config.findNode(config.bootstrap_node_id) == nullptr) {
        return StatusOr<ClusterConfig>(Status::InvalidRequest);
    }
    return StatusOr<ClusterConfig>(std::move(config));
}

}  // namespace statekv
