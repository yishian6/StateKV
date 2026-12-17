#include "config.h"

#include <charconv>
#include <filesystem>
#include <fstream>
#include <limits>
#include <set>
#include <stdexcept>
#include <google/protobuf/text_format.h>

#include "apps/cluster.pb.h"

namespace statekv::app {
std::uint64_t number(const std::string& value) {
    std::uint64_t parsed = 0;
    const auto end = value.data() + value.size();
    const auto result = std::from_chars(value.data(), end, parsed);
    if (result.ec != std::errc{} || result.ptr != end) {
        throw std::invalid_argument("invalid unsigned integer: " + value);
    }
    return parsed;
}

NodeId nodeId(const std::string& value) {
    const auto id = number(value);
    if (!id || id > std::numeric_limits<NodeId>::max()) {
        throw std::invalid_argument("invalid node ID");
    }
    return static_cast<NodeId>(id);
}

Config load(const std::string& path) {
    std::ifstream input(path);
    if (!input) {
        throw std::runtime_error("cannot open config: " + path);
    }
    const std::string text(std::istreambuf_iterator<char>{input}, {});
    Cluster cluster;
    if (input.bad() || !google::protobuf::TextFormat::ParseFromString(text, &cluster) ||
        cluster.members_size() != 3 || cluster.data_root().empty()) {
        throw std::invalid_argument("invalid three-node cluster config: " + path);
    }

    Config config;
    config.root = (std::filesystem::absolute(path).parent_path() / cluster.data_root())
                      .lexically_normal().string();
    config.snapshotEntries = cluster.snapshot_entries();
    std::set<Endpoint> addresses;
    for (const auto& member : cluster.members()) {
        if (!member.id() || member.id() > 3 || config.peers.count(member.id())) {
            throw std::invalid_argument("invalid or duplicate member ID");
        }
        const auto address = boost::asio::ip::make_address_v4(member.address());
        auto endpoint = [&](std::uint32_t port) {
            if (!port || port > 65535 || address.is_unspecified() || address.is_multicast()) {
                throw std::invalid_argument("invalid member endpoint");
            }
            Endpoint value(address, static_cast<unsigned short>(port));
            if (!addresses.insert(value).second) {
                throw std::invalid_argument("duplicate member endpoint");
            }
            return value;
        };
        config.clients.emplace(member.id(), endpoint(member.client_port()));
        config.peers.emplace(member.id(), endpoint(member.raft_port()));
    }
    return config;
}
}  // namespace statekv::app
