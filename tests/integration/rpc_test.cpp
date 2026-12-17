#include "statekv/net/rpc.h"

#include <gtest/gtest.h>
#include <boost/asio/write.hpp>
#include <vector>

namespace statekv::net {
namespace {
using namespace std::chrono_literals;
namespace asio = boost::asio;
using asio::ip::tcp;
using Result = StatusOr<proto::Envelope>;

proto::Envelope packet(std::uint64_t id, bool response = false) {
    proto::Envelope message;
    message.set_protocol_version(1);
    message.set_method(proto::RPC_METHOD_APPEND_ENTRIES);
    message.set_rpc_id(id);
    message.set_from(response ? 2 : 1);
    message.set_response(response);
    return message;
}

class Rpc : public ::testing::Test {
protected:
    asio::io_context io;
    tcp::endpoint address{asio::ip::address_v4::loopback(), 0};
    std::vector<ConnectionToken> tokens;
    std::vector<Status> statuses;
    std::vector<std::uint64_t> replies;
    std::unique_ptr<RpcServer> server;
    std::unique_ptr<RpcClient> client;

    void listen(RpcLimits limits = {}, RpcPort port = RpcPort::Peer) {
        server = std::make_unique<RpcServer>(io, address, port,
            [this](ConnectionToken token, proto::Envelope request) {
                EXPECT_EQ(token.rpcId, request.rpc_id());
                tokens.push_back(token);
            }, limits);
        address = server->endpoint();
    }

    void connect(RpcLimits limits = {}) {
        client = std::make_unique<RpcClient>(io, address, 2, limits);
        ASSERT_TRUE(until([&] { return client->connected() && server->connections() == 1; }));
    }

    template<class Predicate>
    bool until(Predicate complete) {
        auto end = std::chrono::steady_clock::now() + 2s;
        while (!complete() && std::chrono::steady_clock::now() < end) {
            io.run_one_until(end);
        }
        return complete();
    }

    Status call(proto::Envelope request) {
        return client->call(request, [this, id = request.rpc_id()](Result result) {
            statuses.push_back(result.status());
            if (result.status() == Status::Ok) {
                EXPECT_EQ(result.value().rpc_id(), id);
                replies.push_back(id);
            }
        });
    }
};

TEST_F(Rpc, ThreePeersMatchSixIndependentConnections) {
    std::vector<std::unique_ptr<RpcServer>> listeners;
    for (NodeId node = 1; node <= 3; ++node) {
        listeners.push_back(std::make_unique<RpcServer>(io, address, RpcPort::Peer,
            [node](ConnectionToken token, proto::Envelope message) {
                EXPECT_NE(message.from(), node);
                message.set_response(true);
                message.set_from(node);
                EXPECT_EQ(RpcServer::reply(token, message), Status::Ok);
            }));
    }
    std::size_t completed = 0;
    std::vector<std::unique_ptr<RpcClient>> peers;
    for (NodeId from = 1; from <= 3; ++from) {
        for (NodeId to = 1; to <= 3; ++to) {
            if (from == to) {
                continue;
            }
            peers.push_back(std::make_unique<RpcClient>(io, listeners[to - 1]->endpoint(), to));
            ASSERT_TRUE(until([&] { return peers.back()->connected(); }));
            auto request = packet(1);
            request.set_from(from);
            ASSERT_EQ(peers.back()->call(request, [to, &completed](Result result) {
                ASSERT_EQ(result.status(), Status::Ok);
                EXPECT_EQ(result.value().from(), to);
                ++completed;
            }), Status::Ok);
        }
    }
    ASSERT_TRUE(until([&] { return completed == 6; }));
    for (const auto& listener : listeners) {
        EXPECT_EQ(listener->connections(), 2U);
    }
}

TEST_F(Rpc, SlowConsumerCannotGrowServerOutput) {
    RpcLimits limits;
    limits.queuedBytes = 64;
    listen(limits);
    connect();
    ASSERT_EQ(call(packet(1)), Status::Ok);
    ASSERT_TRUE(until([&] { return !tokens.empty(); }));
    auto response = packet(1, true);
    response.set_body(std::string(65, 'a'));
    EXPECT_EQ(RpcServer::reply(tokens.front(), response), Status::Busy);
    EXPECT_EQ(server->connections(), 0U);
    ASSERT_TRUE(until([&] { return statuses.size() == 1; }));
    EXPECT_EQ(statuses.front(), Status::Unavailable);
}

TEST_F(Rpc, ClientPortRoundTrip) {
    listen({}, RpcPort::Client);
    connect();
    auto message = packet(1);
    message.set_method(proto::RPC_METHOD_KV_EXECUTE);
    message.set_from(0);
    ASSERT_EQ(call(message), Status::Ok);
    ASSERT_TRUE(until([&] { return !tokens.empty(); }));
    message.set_from(2);
    message.set_response(true);
    ASSERT_EQ(RpcServer::reply(tokens.front(), message), Status::Ok);
    ASSERT_TRUE(until([&] { return !statuses.empty(); }));
    EXPECT_EQ(statuses.front(), Status::Ok);
}

TEST_F(Rpc, MatchesReorderedResponsesOnOneConnection) {
    listen();
    connect();
    ASSERT_EQ(call(packet(1)), Status::Ok);
    EXPECT_EQ(call(packet(1)), Status::InvalidRequest);
    ASSERT_EQ(call(packet(2)), Status::Ok);
    ASSERT_TRUE(until([&] { return tokens.size() == 2; }));
    EXPECT_EQ(RpcServer::reply(tokens[0], packet(2, true)), Status::InvalidRequest);
    auto wrong = packet(1, true);
    wrong.set_method(proto::RPC_METHOD_REQUEST_VOTE);
    EXPECT_EQ(RpcServer::reply(tokens[0], wrong), Status::InvalidRequest);
    ASSERT_EQ(RpcServer::reply(tokens[1], packet(2, true)), Status::Ok);
    ASSERT_EQ(RpcServer::reply(tokens[0], packet(1, true)), Status::Ok);
    EXPECT_EQ(RpcServer::reply(tokens[0], packet(1, true)), Status::InvalidRequest);
    ASSERT_TRUE(until([&] { return statuses.size() == 2; }));
    EXPECT_EQ(replies, (std::vector<std::uint64_t>{2, 1}));
    EXPECT_EQ(server->connections(), 1U);
}

TEST_F(Rpc, ReconnectInvalidatesOldTokenAndDoesNotReplay) {
    listen();
    connect();
    ASSERT_EQ(call(packet(1)), Status::Ok);
    ASSERT_TRUE(until([&] { return tokens.size() == 1; }));
    server.reset();
    ASSERT_TRUE(until([&] { return !statuses.empty(); }));
    EXPECT_EQ(statuses.front(), Status::Unavailable);
    EXPECT_EQ(call(packet(2)), Status::Unavailable);
    io.run_for(130ms);
    listen();
    ASSERT_TRUE(until([&] { return client->connected(); }));
    ASSERT_EQ(call(packet(1)), Status::Ok);
    ASSERT_TRUE(until([&] { return tokens.size() == 2; }));
    EXPECT_EQ(RpcServer::reply(tokens.front(), packet(1, true)), Status::Unavailable);
    ASSERT_EQ(RpcServer::reply(tokens.back(), packet(1, true)), Status::Ok);
    ASSERT_TRUE(until([&] { return statuses.size() == 2; }));
    EXPECT_EQ(statuses.back(), Status::Ok);
    EXPECT_EQ(tokens.size(), 2U);
}

TEST_F(Rpc, BoundsQueueAndIgnoresLateReply) {
    listen();
    RpcLimits limits;
    limits.inFlight = 1;
    limits.queuedBytes = 128;
    limits.timeout = 150ms;
    connect(limits);
    auto large = packet(1);
    large.set_body(std::string(128, 'x'));
    EXPECT_EQ(call(large), Status::Busy);
    ASSERT_EQ(call(packet(1)), Status::Ok);
    EXPECT_EQ(call(packet(2)), Status::Busy);
    ASSERT_TRUE(until([&] { return !statuses.empty(); }));
    ASSERT_EQ(statuses.front(), Status::Timeout);
    ASSERT_EQ(tokens.size(), 1U);
    ASSERT_EQ(RpcServer::reply(tokens.front(), packet(1, true)), Status::Ok);
    ASSERT_EQ(call(packet(2)), Status::Ok);
    ASSERT_TRUE(until([&] { return tokens.size() == 2; }));
    ASSERT_EQ(RpcServer::reply(tokens.back(), packet(2, true)), Status::Ok);
    ASSERT_TRUE(until([&] { return statuses.size() == 2; }));
    EXPECT_EQ(replies, (std::vector<std::uint64_t>{2}));
}

TEST_F(Rpc, ClosesSlowPartialFrameAndLimitsConnections) {
    RpcLimits limits;
    limits.connections = 1;
    limits.idle = 200ms;
    listen(limits);
    tcp::socket slow(io), extra(io);
    slow.connect(address);
    ASSERT_EQ(asio::write(slow, asio::buffer("x", 1)), 1U);
    ASSERT_TRUE(until([&] { return server->connections() == 1; }));
    extra.connect(address);
    char byte;
    bool rejected = false;
    extra.async_read_some(asio::buffer(&byte, 1), [&](auto ec, auto) { rejected = !!ec; });
    ASSERT_TRUE(until([&] { return rejected; }));
    EXPECT_EQ(server->connections(), 1U);
    EXPECT_TRUE(until([&] { return server->connections() == 0; }));
    EXPECT_TRUE(tokens.empty());
}

TEST_F(Rpc, RejectsWrongResponseSource) {
    listen();
    connect();
    ASSERT_EQ(call(packet(3)), Status::Ok);
    ASSERT_TRUE(until([&] { return !tokens.empty(); }));
    auto wrong = packet(3, true);
    wrong.set_from(3);
    ASSERT_EQ(RpcServer::reply(tokens.front(), wrong), Status::Ok);
    ASSERT_TRUE(until([&] { return !statuses.empty(); }));
    EXPECT_EQ(statuses.front(), Status::Unavailable);
}

TEST_F(Rpc, ClientPortDoesNotDispatchPeerTraffic) {
    listen({}, RpcPort::Client);
    connect();
    ASSERT_EQ(call(packet(1)), Status::Ok);
    ASSERT_TRUE(until([&] { return !statuses.empty(); }));
    EXPECT_EQ(statuses.front(), Status::Unavailable);
    EXPECT_TRUE(tokens.empty());
}
}  // namespace
}  // namespace statekv::net
