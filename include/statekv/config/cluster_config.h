/**
 * @file cluster_config.h
 * @brief 定义固定三节点集群的配置模型与文本配置加载入口。
 */

#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "statekv/common/status.h"

namespace statekv {

/// 首版固定三投票成员；节点地址、端口与目录由配置决定。
inline constexpr std::size_t kClusterNodeCount = 3;

struct NodeConfig {
    std::uint32_t id = 0;
    std::string host;
    std::uint32_t client_port = 0;
    std::uint32_t raft_port = 0;
    std::string data_dir;  ///< 解析后的节点私有目录。
};

struct ClusterConfig {
    std::string cluster_id;
    std::uint32_t bootstrap_node_id = 0;
    std::vector<NodeConfig> nodes;

    /// @return 匹配 id 的节点；不存在时返回 nullptr。
    const NodeConfig* findNode(std::uint32_t id) const noexcept;
};

/**
 * @brief 读取 protobuf text 格式的集群配置并校验。
 * @return 文件不可读返回 Unavailable；内容非法返回 InvalidRequest。
 * @note 相对 data_dir 按配置文件所在目录解析；必须恰好配置三个投票成员。
 */
StatusOr<ClusterConfig> loadClusterConfig(const std::string& path);

}  // namespace statekv
