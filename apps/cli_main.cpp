/**
 * @file cli_main.cpp
 * @brief M2 手工与集群测试使用的命令行客户端，负责读请求路由和写请求重试去重。
 */

#include <algorithm>
#include <cstdint>
#include <iostream>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <brpc/channel.h>
#include <brpc/controller.h>
#include "parse_integer.h"

#include "kv.pb.h"
#include "statekv/config/cluster_config.h"

namespace {

struct Arguments {
    std::string config_path;
    std::uint32_t node_id = 0;
    std::string client_id;
    std::uint64_t request_id = 0;
    int timeout_ms = 3000;
    bool direct = false;
    std::vector<std::string> command;
};

void printUsage(const char* program) {
    std::cerr << "usage: " << program
              << " --config FILE --node ID [--client-id ID --request-id N] "
                 "[--timeout-ms MS] [--direct]"
                 " get KEY | put KEY VALUE | delete KEY | cas KEY EXPECTED VALUE\n";
}

bool parseArguments(int argc, char** argv, Arguments& args) {
    for (int i = 1; i < argc; ++i) {
        const std::string_view option = argv[i];
        if (option.empty() || option.front() != '-') {
            args.command.assign(argv + i, argv + argc);
            break;
        }
        if (option == "--direct") {
            args.direct = true;
            continue;
        }
        if (++i == argc) return false;
        const char* value = argv[i];
        if (option == "--config") {
            args.config_path = value;
        } else if (option == "--client-id") {
            args.client_id = value;
        } else if (option == "--node") {
            if (!statekv::parseInteger(value, args.node_id)) return false;
        } else if (option == "--request-id") {
            if (!statekv::parseInteger(value, args.request_id)) return false;
        } else if (option == "--timeout-ms") {
            if (!statekv::parseInteger(value, args.timeout_ms)) return false;
        } else {
            return false;
        }
    }
    return !args.config_path.empty() && args.node_id != 0 && !args.command.empty() &&
           args.timeout_ms > 0;
}

std::string statusName(statekv::v4::KvResponse::Status status) {
    using Reply = statekv::v4::KvResponse;
    if (status == Reply::STATUS_UNSPECIFIED || !Reply::Status_IsValid(status)) {
        return "UNSPECIFIED";
    }
    return Reply::Status_Name(status);
}

std::string escapeValue(const std::string& value) {
    std::string escaped;
    escaped.reserve(value.size());
    for (const unsigned char byte : value) {
        switch (byte) {
            case '\\':
                escaped += "\\\\";
                break;
            case '"':
                escaped += "\\\"";
                break;
            case '\n':
                escaped += "\\n";
                break;
            case '\r':
                escaped += "\\r";
                break;
            case '\t':
                escaped += "\\t";
                break;
            default:
                if (byte >= 0x20 && byte < 0x7f) {
                    escaped.push_back(static_cast<char>(byte));
                } else {
                    escaped += "\\x";
                    const char* hex = "0123456789abcdef";
                    escaped.push_back(hex[(byte >> 4) & 0x0f]);
                    escaped.push_back(hex[byte & 0x0f]);
                }
                break;
        }
    }
    return escaped;
}

void printResponse(const statekv::v4::KvRequest& request,
                   const statekv::v4::KvResponse& response) {
    std::cout << "KV_STATUS_" << statusName(response.status());
    if (request.op() == statekv::v4::KvRequest::OP_GET) {
        std::cout << " value=\"" << escapeValue(response.value()) << "\"";
    }
    std::cout << " revision=" << response.revision();
    if (response.leader_hint() != 0) {
        std::cout << " leader_hint=" << response.leader_hint();
    }
    std::cout << '\n';
}

bool callNode(const statekv::NodeConfig& node, const statekv::v4::KvRequest& request,
              int timeout_ms, statekv::v4::KvResponse& response, std::string& error) {
    brpc::ChannelOptions options;
    options.max_retry = 0;
    options.timeout_ms = timeout_ms;
    brpc::Channel channel;
    const std::string address = node.host + ":" + std::to_string(node.client_port);
    if (channel.Init(address.c_str(), &options) != 0) {
        error = "channel init failed";
        return false;
    }
    brpc::Controller controller;
    controller.set_timeout_ms(timeout_ms);
    statekv::v4::KVService_Stub stub(&channel);
    if (request.op() == statekv::v4::KvRequest::OP_GET) {
        stub.Read(&controller, &request, &response, nullptr);
    } else {
        stub.Mutate(&controller, &request, &response, nullptr);
    }
    if (controller.Failed()) {
        error = controller.ErrorText();
        return false;
    }
    return true;
}

}  // namespace

int main(int argc, char** argv) {
    Arguments args;
    if (!parseArguments(argc, argv, args)) {
        printUsage(argv[0]);
        return 2;
    }

    auto loaded = statekv::loadClusterConfig(args.config_path);
    if (loaded.status() != statekv::Status::Ok) {
        std::cerr << "failed to load cluster config\n";
        return 1;
    }
    const auto config = std::move(loaded).value();
    const auto* target = config.findNode(args.node_id);
    if (target == nullptr) {
        std::cerr << "node id is not present in cluster config\n";
        return 1;
    }

    statekv::v4::KvRequest request;
    const auto& action = args.command[0];
    if (action == "get") {
        if (args.command.size() != 2) {
            printUsage(argv[0]);
            return 2;
        }
        request.set_op(statekv::v4::KvRequest::OP_GET);
        request.set_key(args.command[1]);
        request.set_request_id(0);
    } else if (action == "put" || action == "delete" || action == "cas") {
        const std::size_t expected = action == "cas" ? 4 : (action == "put" ? 3 : 2);
        if (args.command.size() != expected) {
            printUsage(argv[0]);
            return 2;
        }
        if (args.client_id.empty() || args.request_id == 0) {
            std::cerr << "writes require --client-id and positive --request-id\n";
            return 2;
        }
        request.set_key(args.command[1]);
        request.set_client_id(args.client_id);
        request.set_request_id(args.request_id);
        if (action == "put") {
            request.set_op(statekv::v4::KvRequest::OP_PUT);
            request.set_value(args.command[2]);
        } else if (action == "delete") {
            request.set_op(statekv::v4::KvRequest::OP_DELETE);
        } else {
            request.set_op(statekv::v4::KvRequest::OP_CAS);
            request.set_value(args.command[3]);
            std::uint64_t revision = 0;
            if (!statekv::parseInteger(args.command[2], revision)) {
                std::cerr << "invalid expected revision\n";
                return 2;
            }
            request.set_expected_revision(revision);
        }
    } else {
        printUsage(argv[0]);
        return 2;
    }

    std::set<std::uint32_t> tried;
    std::uint32_t current = args.node_id;
    std::string last_error;
    const int max_attempts = args.direct ? 1 : static_cast<int>(config.nodes.size()) * 3;
    for (int attempt = 0; attempt < max_attempts; ++attempt) {
        const auto* node = config.findNode(current);
        if (node == nullptr) {
            break;
        }
        tried.insert(current);
        statekv::v4::KvResponse response;
        if (callNode(*node, request, args.timeout_ms, response, last_error)) {
            if (args.direct || response.status() != statekv::v4::KvResponse::NOT_LEADER) {
                printResponse(request, response);
                return response.status() == statekv::v4::KvResponse::OK ? 0 : 3;
            }
            const auto hint = response.leader_hint();
            if (hint != 0 && config.findNode(hint) != nullptr && hint != current) {
                current = hint;
                continue;
            }
        }

        if (args.direct) break;
        const auto next = std::find_if(config.nodes.begin(), config.nodes.end(),
            [&](const auto& candidate) { return !tried.count(candidate.id); });
        if (next == config.nodes.end()) break;
        current = next->id;
    }

    if (!last_error.empty()) {
        std::cerr << "request failed: " << last_error << '\n';
    } else {
        std::cerr << "no leader available\n";
    }
    return 1;
}
