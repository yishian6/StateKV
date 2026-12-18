/**
 * @file cluster_config_test.cpp
 * @brief 验证三节点集群配置解析、端口/身份校验与相对目录解析。
 */

#include <gtest/gtest.h>

#include <fstream>
#include <string>

#include "statekv/config/cluster_config.h"
#include "support/temp_dir.h"

namespace {

using statekv::ClusterConfig;
using statekv::Status;
using statekv::test::TempDir;

std::string ValidConfig() {
    return "cluster_id: \"demo\"\n"
           "bootstrap_node_id: 1\n"
           "nodes { id: 1 host: \"127.0.0.1\" client_port: 7101 raft_port: 8101 data_dir: \"n1\" }\n"
           "nodes { id: 2 host: \"127.0.0.1\" client_port: 7102 raft_port: 8102 data_dir: \"n2\" }\n"
           "nodes { id: 3 host: \"127.0.0.1\" client_port: 7103 raft_port: 8103 data_dir: \"n3\" }\n";
}

void WriteFile(const std::string& path, const std::string& content) {
    std::ofstream output(path, std::ios::binary);
    ASSERT_TRUE(output.good());
    output << content;
    ASSERT_TRUE(output.good());
}

TEST(ClusterConfigTest, LoadsValidConfigAndResolvesRelativeDataDir) {
    TempDir dir;
    const std::string path = dir.path() + "/cluster.textproto";
    WriteFile(path, ValidConfig());

    auto loaded = statekv::loadClusterConfig(path);
    ASSERT_EQ(loaded.status(), Status::Ok);
    const ClusterConfig config = std::move(loaded).value();
    EXPECT_EQ(config.cluster_id, "demo");
    EXPECT_EQ(config.bootstrap_node_id, 1U);
    ASSERT_EQ(config.nodes.size(), 3U);
    const auto* node = config.findNode(2);
    ASSERT_NE(node, nullptr);
    EXPECT_EQ(node->client_port, 7102U);
    EXPECT_EQ(node->raft_port, 8102U);
    EXPECT_EQ(node->data_dir, dir.path() + "/n2");
    EXPECT_EQ(config.findNode(4), nullptr);
}

TEST(ClusterConfigTest, RejectsWrongNodeCount) {
    TempDir dir;
    const std::string path = dir.path() + "/cluster.textproto";
    WriteFile(path, "cluster_id: \"demo\" bootstrap_node_id: 1\n"
                    "nodes { id: 1 host: \"127.0.0.1\" client_port: 7101 raft_port: 8101 data_dir: \"n1\" }\n"
                    "nodes { id: 2 host: \"127.0.0.1\" client_port: 7102 raft_port: 8102 data_dir: \"n2\" }\n");
    EXPECT_EQ(statekv::loadClusterConfig(path).status(), Status::InvalidRequest);
}

TEST(ClusterConfigTest, RejectsDuplicateIdsAndEndpoints) {
    TempDir dir;
    const std::string duplicate_id = dir.path() + "/duplicate_id.textproto";
    WriteFile(duplicate_id, "cluster_id: \"demo\" bootstrap_node_id: 1\n"
                            "nodes { id: 1 host: \"127.0.0.1\" client_port: 7101 raft_port: 8101 data_dir: \"n1\" }\n"
                            "nodes { id: 1 host: \"127.0.0.1\" client_port: 7102 raft_port: 8102 data_dir: \"n2\" }\n"
                            "nodes { id: 3 host: \"127.0.0.1\" client_port: 7103 raft_port: 8103 data_dir: \"n3\" }\n");
    EXPECT_EQ(statekv::loadClusterConfig(duplicate_id).status(), Status::InvalidRequest);

    const std::string duplicate_port = dir.path() + "/duplicate_port.textproto";
    WriteFile(duplicate_port, "cluster_id: \"demo\" bootstrap_node_id: 1\n"
                              "nodes { id: 1 host: \"127.0.0.1\" client_port: 7101 raft_port: 8101 data_dir: \"n1\" }\n"
                              "nodes { id: 2 host: \"127.0.0.1\" client_port: 7102 raft_port: 8101 data_dir: \"n2\" }\n"
                              "nodes { id: 3 host: \"127.0.0.1\" client_port: 7103 raft_port: 8103 data_dir: \"n3\" }\n");
    EXPECT_EQ(statekv::loadClusterConfig(duplicate_port).status(), Status::InvalidRequest);
}

TEST(ClusterConfigTest, RejectsMissingBootstrapNode) {
    TempDir dir;
    const std::string path = dir.path() + "/cluster.textproto";
    WriteFile(path, "cluster_id: \"demo\" bootstrap_node_id: 4\n"
                    "nodes { id: 1 host: \"127.0.0.1\" client_port: 7101 raft_port: 8101 data_dir: \"n1\" }\n"
                    "nodes { id: 2 host: \"127.0.0.1\" client_port: 7102 raft_port: 8102 data_dir: \"n2\" }\n"
                    "nodes { id: 3 host: \"127.0.0.1\" client_port: 7103 raft_port: 8103 data_dir: \"n3\" }\n");
    EXPECT_EQ(statekv::loadClusterConfig(path).status(), Status::InvalidRequest);
}

TEST(ClusterConfigTest, RejectsInvalidPortAndEmptyClusterId) {
    TempDir dir;
    const std::string bad_port = dir.path() + "/bad_port.textproto";
    WriteFile(bad_port, "cluster_id: \"demo\" bootstrap_node_id: 1\n"
                        "nodes { id: 1 host: \"127.0.0.1\" client_port: 0 raft_port: 8101 data_dir: \"n1\" }\n"
                        "nodes { id: 2 host: \"127.0.0.1\" client_port: 7102 raft_port: 8102 data_dir: \"n2\" }\n"
                        "nodes { id: 3 host: \"127.0.0.1\" client_port: 7103 raft_port: 8103 data_dir: \"n3\" }\n");
    EXPECT_EQ(statekv::loadClusterConfig(bad_port).status(), Status::InvalidRequest);

    const std::string empty_cluster = dir.path() + "/empty_cluster.textproto";
    WriteFile(empty_cluster, "bootstrap_node_id: 1\n" + ValidConfig().substr(ValidConfig().find("nodes")));
    EXPECT_EQ(statekv::loadClusterConfig(empty_cluster).status(), Status::InvalidRequest);
}

TEST(ClusterConfigTest, RejectsUnreadableAndMalformedText) {
    TempDir dir;
    EXPECT_EQ(statekv::loadClusterConfig(dir.path() + "/missing.textproto").status(),
              Status::Unavailable);
    const std::string malformed = dir.path() + "/malformed.textproto";
    WriteFile(malformed, "not a valid config");
    EXPECT_EQ(statekv::loadClusterConfig(malformed).status(), Status::InvalidRequest);
}

}  // namespace
