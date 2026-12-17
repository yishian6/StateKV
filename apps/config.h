#pragma once

#include <cstdint>
#include <map>
#include <string>
#include <boost/asio/ip/tcp.hpp>

#include "statekv/common/types.h"

namespace statekv::app {
using Endpoint = boost::asio::ip::tcp::endpoint;
struct Config {
    std::map<NodeId, Endpoint> clients;
    std::map<NodeId, Endpoint> peers;
    std::string root;
    std::uint32_t snapshotEntries;
};

Config load(const std::string& path);
std::uint64_t number(const std::string& value);
NodeId nodeId(const std::string& value);
}  // namespace statekv::app
