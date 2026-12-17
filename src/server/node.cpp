#include "statekv/server/node.h"

#include <atomic>
#include <future>
#include <random>
#include <set>
#include <stdexcept>
#include <thread>
#include <boost/asio/steady_timer.hpp>

#include "kv_service.h"
#include "statekv/server/bounded_queue.h"
#include "statekv/storage/wal_storage.h"

namespace statekv::server {
namespace {
using namespace std::chrono_literals;
using Token = net::ConnectionToken;
using Envelope = proto::Envelope;

struct PeerEvent {
    NodeId peer;
    Token token;
    Envelope message;
};

NodeConfig validate(NodeConfig config) {
    if (config.members.size() != 3 || !config.members.count(config.id) ||
        config.dataDir.empty() || !config.clientQueue || !config.maxPending ||
        !config.maxUncommitted || config.timeout <= 0ms || config.timeout > 60s) {
        throw std::invalid_argument("invalid node configuration");
    }
    std::set<Endpoint> endpoints;
    for (const auto& member : config.members) {
        if (!member.first || !member.second.port() || !endpoints.insert(member.second).second) {
            throw std::invalid_argument("invalid peer address");
        }
    }
    return config;
}
}  // namespace

struct Node::Impl : Transport {
    const NodeConfig config;
    std::atomic<bool> stopping{false};
    std::atomic<bool> fault{false};
    BoundedQueue<PeerEvent> inbound{64}, outbound{64};
    BoundedQueue<ClientRequest> requests;
    BoundedQueue<ClientReply> replies;
    Token currentRequest{};  // 仅 Owner 在 onMessage 同步生成响应时使用。

    boost::asio::io_context io;
    boost::asio::steady_timer timer{io};
    std::map<NodeId, std::unique_ptr<net::RpcClient>> peers;
    std::unique_ptr<net::RpcServer> peerServer, clientServer;
    Endpoint clientAddress;
    std::thread owner, network;

    explicit Impl(NodeConfig cfg)
        : config(validate(std::move(cfg))), requests(config.clientQueue), replies(config.maxPending + config.clientQueue) {
        setupNetwork();
        std::promise<void> ready;
        auto recovered = ready.get_future();
        owner = std::thread([this, signal = std::move(ready)]() mutable {
            bool started = false;
            try {
                runOwner(signal, started);
            } catch (...) {
                fault = true;
                if (!started) {
                    signal.set_exception(std::current_exception());
                }
            }
        });
        try {
            recovered.get();
            pump();
            network = std::thread([this] {
                try {
                    io.run();
                } catch (...) {
                    fault = true;
                    stopping = true;
                }
            });
        } catch (...) {
            stopping = true;
            owner.join();
            throw;
        }
    }

    ~Impl() override {
        stopping = true;
        io.stop();
        network.join();
        owner.join();
    }

    void setupNetwork() {
        peerServer = std::make_unique<net::RpcServer>(io, config.members.at(config.id),
            net::RpcPort::Peer, [this](Token token, Envelope message) {
                const NodeId source = message.from();
                if (!fault && peers.count(source)) {
                    // 满时等价于丢包，由 Raft 超时重试，I/O 线程不等待。
                    if (!inbound.tryPush({source, token, std::move(message)})) {
                        return;
                    }
                }
            });
        net::RpcLimits limits;
        limits.timeout = config.timeout + 1s;
        clientServer = std::make_unique<net::RpcServer>(io, config.client, net::RpcPort::Client,
            [this](Token token, Envelope message) { receiveClient(token, message); }, limits);
        clientAddress = clientServer->endpoint();
        for (const auto& member : config.members) {
            if (member.first != config.id) {
                peers.emplace(member.first,
                    std::make_unique<net::RpcClient>(io, member.second, member.first));
            }
        }
    }

    void receiveClient(Token token, const Envelope& message) {
        proto::KvRequest request;
        proto::KvResponse rejection;
        if (stopping || fault) {
            rejection.set_status(proto::KV_STATUS_UNAVAILABLE);
        } else if (message.body().size() > 68 * 1024 ||
                   !request.ParseFromString(message.body()) || !KVStateMachine::validRequest(request)) {
            rejection.set_status(proto::KV_STATUS_INVALID_REQUEST);
        } else if (!requests.tryPush({token, std::move(request),
                                      std::chrono::steady_clock::now() + config.timeout})) {
            rejection.set_status(proto::KV_STATUS_BUSY);
        } else {
            return;
        }
        respond({token, std::move(rejection)});
    }

    void respond(const ClientReply& reply) {
        Envelope response;
        response.set_protocol_version(kRaftProtocolVersion);
        response.set_rpc_id(reply.token.rpcId);
        response.set_method(proto::RPC_METHOD_KV_EXECUTE);
        response.set_response(true);
        response.set_from(config.id);
        if (!reply.result.SerializeToString(response.mutable_body())) {
            throw std::runtime_error("KV response serialization failed");
        }
        if (net::RpcServer::reply(reply.token, response) != Status::Ok) {
            return;  // 原连接已不可用，不向新连接重发。
        }
    }

    // 不为每条消息创建无界 post。每轮限制批量，并优先发送共识消息。
    void pump() {
        for (int i = 0; i < 32; ++i) {
            auto event = outbound.tryPop();
            if (!event) {
                break;
            }
            if (event->message.response()) {
                if (net::RpcServer::reply(event->token, event->message) != Status::Ok) {
                    continue;
                }
            } else {
                auto status = peers.at(event->peer)->call(event->message,
                    [this](StatusOr<Envelope> result) {
                        if (result.status() != Status::Ok || stopping || fault) {
                            return;
                        }
                        const NodeId source = result.value().from();
                        if (!inbound.tryPush({source, {}, std::move(result).value()})) {
                            return;
                        }
                    });
                if (status != Status::Ok) {
                    continue;
                }
            }
        }
        for (int i = 0; i < 32; ++i) {
            auto reply = replies.tryPop();
            if (!reply) {
                break;
            }
            respond(*reply);
        }
        timer.expires_after(1ms);
        timer.async_wait([this](boost::system::error_code ec) {
            if (!ec && !stopping) {
                pump();
            }
        });
    }

    void send(NodeId peer, Envelope message) override {
        Token token = message.response() ? currentRequest : Token{};
        if (!outbound.tryPush({peer, token, std::move(message)})) {
            return;  // 传输层允许丢包。
        }
    }

    void runOwner(std::promise<void>& ready, bool& started) {
        auto opened = WalStorage::open(config.dataDir);
        if (opened.status() != Status::Ok) {
            throw std::runtime_error("cannot open WAL in " + config.dataDir);
        }
        auto storage = std::move(opened).value();
        SystemClock clock;
        KvService service(config.maxPending, config.maxUncommitted, [this](ClientReply reply) {
            if (!replies.tryPush(std::move(reply))) {
                return;  // 输出拥塞时由客户端超时处理未知结果，不撤销日志。
            }
        });
        RaftConfig raft;
        raft.nodeId = config.id;
        for (const auto& member : config.members) {
            if (member.first != config.id) {
                raft.peers.push_back(member.first);
            }
        }
        raft.randomSeed = std::random_device{}() ^ config.id;
        raft.snapshotThreshold = config.snapshotThreshold;
        raft.snapshotData = [&] { return service.machine().serializeSnapshot(); };
        raft.restoreSnapshot = [&](const std::string& bytes) {
            return service.machine().restoreSnapshot(bytes);
        };
        std::unique_ptr<RaftCore> core;
        auto created = RaftCore::create(raft, *storage, *this, clock,
            [&](const proto::LogEntry& entry) { service.apply(*core, entry); });
        if (created.status() != Status::Ok) {
            throw std::runtime_error("Raft recovery failed in " + config.dataDir);
        }
        core = std::move(created).value();
        ready.set_value();
        started = true;

        while (!stopping && !core->failed()) {
            core->tick();
            for (int i = 0; i < 16 && !core->failed(); ++i) {
                auto event = inbound.tryPop();
                if (!event) {
                    break;
                }
                currentRequest = event->token;
                core->onMessage(event->message);
                currentRequest = {};
                service.poll(*core);
            }
            service.poll(*core);
            if (!core->failed()) {
                if (auto request = requests.tryPop()) {
                    service.propose(*core, *request);
                    continue;
                }
            }
            std::this_thread::sleep_for(1ms);
        }
        if (core->failed()) {
            fault = true;
            service.poll(*core);
        }
    }
};

Node::Node(NodeConfig config) : impl_(std::make_unique<Impl>(std::move(config))) {}
Node::~Node() = default;
Endpoint Node::clientEndpoint() const { return impl_->clientAddress; }
bool Node::failed() const { return impl_->fault.load(); }
}  // namespace statekv::server
