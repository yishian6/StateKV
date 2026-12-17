#include <chrono>
#include <iomanip>
#include <iostream>
#include <random>
#include <stdexcept>

#include "config.h"
#include "statekv/net/rpc.h"

namespace {
using namespace statekv;
using namespace std::chrono_literals;

struct Options {
    std::string config = "config/cluster.textproto";
    NodeId node = 1;
    proto::KvRequest request;
};

Options parse(int argc, char** argv) {
    Options options;
    auto& command = options.request;
    int i = 1;
    while (i + 1 < argc) {
        std::string flag = argv[i];
        if (flag == "--config") {
            options.config = argv[i + 1];
        } else if (flag == "--node") {
            options.node = app::nodeId(argv[i + 1]);
        } else if (flag == "--client-id") {
            command.set_client_id(argv[i + 1]);
        } else if (flag == "--request-id") {
            command.set_request_id(app::number(argv[i + 1]));
            if (!command.request_id()) {
                throw std::invalid_argument("request ID starts at 1");
            }
        } else {
            break;
        }
        i += 2;
    }
    if (command.client_id().empty() != (command.request_id() == 0)) {
        throw std::invalid_argument("provide --client-id and --request-id together");
    }
    if (command.client_id().empty()) {
        std::random_device random;
        command.set_client_id("cli-" + std::to_string(random()) + "-" + std::to_string(random()));
        command.set_request_id(1);
    }
    const std::string op = i < argc ? argv[i] : "";
    if (op == "put" && argc - i == 3) {
        command.set_op(proto::KV_OP_PUT);
        command.set_value(argv[i + 2]);
    } else if (op == "cas" && argc - i == 4) {
        command.set_op(proto::KV_OP_CAS);
        command.set_expected_revision(app::number(argv[i + 2]));
        command.set_value(argv[i + 3]);
    } else if ((op == "delete" || op == "get") && argc - i == 2) {
        command.set_op(op == "get" ? proto::KV_OP_GET : proto::KV_OP_DELETE);
    } else {
        throw std::invalid_argument(
            "usage: statekv-cli [--config FILE] [--node ID] [--client-id ID --request-id N] "
            "put KEY VALUE | get KEY | delete KEY | cas KEY REVISION VALUE");
    }
    command.set_key(argv[i + 1]);
    return options;
}

int execute(const Options& options) {
    const auto config = app::load(options.config);
    if (!config.clients.count(options.node)) {
        throw std::invalid_argument("node ID missing from config");
    }
    proto::Envelope message;
    message.set_protocol_version(1);
    message.set_rpc_id(1);
    message.set_method(proto::RPC_METHOD_KV_EXECUTE);
    if (!options.request.SerializeToString(message.mutable_body())) {
        throw std::runtime_error("cannot serialize KV request");
    }
    boost::asio::io_context io;
    bool done = false;
    proto::KvResponse response;
    net::RpcClient client(io, config.clients.at(options.node), options.node);
    auto deadline = std::chrono::steady_clock::now() + 2s;
    while (!client.connected() && std::chrono::steady_clock::now() < deadline) {
        io.run_one_until(deadline);
    }
    if (!client.connected()) {
        throw std::runtime_error("connection timeout");
    }
    auto status = client.call(message, [&](auto result) {
        done = true;
        if (result.status() != Status::Ok || !response.ParseFromString(result.value().body())) {
            response.Clear();
        }
    });
    if (status != Status::Ok) {
        throw std::runtime_error("cannot enqueue RPC");
    }
    while (!done) {
        io.run_one();
    }
    if (response.status() == proto::KV_STATUS_UNSPECIFIED) {
        throw std::runtime_error("RPC failed, operation outcome unknown");
    }
    std::cout << proto::KvStatus_Name(response.status()) << " node=" << options.node
              << " revision=" << response.revision();
    if (response.leader_hint()) {
        std::cout << " leader_hint=" << response.leader_hint();
    }
    if (options.request.op() == proto::KV_OP_GET && response.status() == proto::KV_STATUS_OK) {
        std::cout << " value=" << std::quoted(response.value());
    }
    std::cout << '\n';
    return response.status() == proto::KV_STATUS_OK ? 0 : 3;
}
}  // namespace

int main(int argc, char** argv) {
    try {
        return execute(parse(argc, argv));
    } catch (const std::exception& error) {
        std::cerr << "statekv-cli: " << error.what() << '\n';
        return 1;
    }
}
