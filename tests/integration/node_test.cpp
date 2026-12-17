#include "statekv/server/node.h"

#include <gtest/gtest.h>
#include <boost/asio/write.hpp>
#include <array>
#include <chrono>
#include <vector>

#include "statekv/server/bounded_queue.h"
#include "statekv/server/pending_table.h"
#include "../storage_fault/test_util.h"

namespace statekv::server {
namespace {
using namespace std::chrono_literals;
using Steady = std::chrono::steady_clock;
using boost::asio::ip::tcp;

TEST(ServerQueues, ClientSaturationDoesNotConsumeControlCapacity) {
    BoundedQueue<int> requests(1), control(1);
    ASSERT_TRUE(requests.tryPush(1));
    EXPECT_FALSE(requests.tryPush(2));
    EXPECT_TRUE(control.tryPush(42));
    EXPECT_EQ(control.tryPop(), 42);
    EXPECT_EQ(requests.tryPop(), 1);
    EXPECT_FALSE(requests.tryPop());
}

TEST(PendingTable, RequiresBothIndexAndTerm) {
    PendingTable table(1);
    ASSERT_TRUE(table.add(10, {2, {{}, 7}, Steady::now()}));
    EXPECT_TRUE(table.full());
    EXPECT_FALSE(table.add(11, {2, {}, Steady::now()}));
    EXPECT_FALSE(table.take(10, 3));
    EXPECT_FALSE(table.take(11, 2));
    auto match = table.take(10, 2);
    ASSERT_TRUE(match);
    EXPECT_EQ(match->token.rpcId, 7U);
    EXPECT_FALSE(table.full());
}

class NodeCluster : public ::testing::Test {
protected:
    boost::asio::io_context io;
    Endpoint bind{boost::asio::ip::address_v4::loopback(), 0};
    std::array<test::TempDir, 3> dirs;
    std::array<NodeConfig, 3> configs;
    std::array<std::unique_ptr<Node>, 3> nodes;
    std::array<std::unique_ptr<net::RpcClient>, 3> clients;
    std::uint64_t serial = 0;

    void SetUp() override {
        std::vector<std::unique_ptr<tcp::acceptor>> reserved;
        std::map<NodeId, Endpoint> members;
        for (NodeId id = 1; id <= 3; ++id) {
            reserved.push_back(std::make_unique<tcp::acceptor>(io, bind));
            members[id] = reserved.back()->local_endpoint();
        }
        for (std::size_t i = 0; i < 3; ++i) {
            auto& cfg = configs[i];
            cfg.id = i + 1;
            cfg.members = members;
            cfg.client = bind;
            cfg.dataDir = dirs[i].path();
            cfg.snapshotThreshold = 4;
            cfg.clientQueue = 4;
            cfg.maxUncommitted = 2;
            cfg.timeout = 800ms;
            reserved[i].reset();
            start(i);
        }
    }

    void start(std::size_t i) {
        nodes[i] = std::make_unique<Node>(configs[i]);
        clients[i] = std::make_unique<net::RpcClient>(io, nodes[i]->clientEndpoint(), i + 1);
    }

    void stop(std::size_t i) {
        clients[i].reset();
        nodes[i].reset();
    }

    template<class Predicate>
    bool until(Predicate done) {
        const auto end = Steady::now() + 4s;
        while (!done() && Steady::now() < end) {
            io.run_one_until(end);
        }
        return done();
    }

    proto::Envelope makeRequest(proto::KvOperation op, std::string value = {}, Index revision = 0) {
        proto::KvRequest command;
        command.set_client_id("client-" + std::to_string(++serial));
        command.set_request_id(1);
        command.set_op(op);
        command.set_key("key");
        command.set_value(std::move(value));
        command.set_expected_revision(revision);
        proto::Envelope request;
        request.set_protocol_version(1);
        request.set_rpc_id(serial);
        request.set_method(proto::RPC_METHOD_KV_EXECUTE);
        EXPECT_TRUE(command.SerializeToString(request.mutable_body()));
        return request;
    }

    proto::KvResponse execute(std::size_t node, const proto::Envelope& request) {
        auto result = std::make_shared<proto::KvResponse>();
        if (!until([&] { return clients[node]->connected(); })) {
            ADD_FAILURE() << "connect timeout";
            return {};
        }
        auto status = clients[node]->call(request, [result](auto response) {
            if (response.status() != Status::Ok ||
                !result->ParseFromString(response.value().body())) {
                ADD_FAILURE() << "RPC unsuccessful";
                result->set_status(proto::KV_STATUS_UNAVAILABLE);
            }
        });
        EXPECT_EQ(status, Status::Ok);
        EXPECT_TRUE(until([&] { return result->status() != proto::KV_STATUS_UNSPECIFIED; }));
        return *result;
    }

    std::size_t findLeader() {
        const auto end = Steady::now() + 6s;
        while (Steady::now() < end) {
            for (std::size_t i = 0; i < 3; ++i) {
                if (!nodes[i]) {
                    continue;
                }
                const auto result = execute(i, makeRequest(proto::KV_OP_GET));
                if (result.status() == proto::KV_STATUS_NOT_FOUND ||
                    result.status() == proto::KV_STATUS_OK) {
                    return i;
                }
            }
            io.run_for(25ms);
        }
        return 3;
    }
};

TEST_F(NodeCluster, ApplyBeforeReplyAndRecoverFromSnapshot) {
    auto leader = findLeader();
    ASSERT_LT(leader, 3U);
    const auto follower = (leader + 1) % 3;
    // 被查询的副本可能还没收到新 Leader 的第一条心跳。
    auto redirect = execute(follower, makeRequest(proto::KV_OP_GET));
    const auto end = Steady::now() + 1s;
    while (redirect.leader_hint() == 0 && Steady::now() < end) {
        io.run_for(20ms);
        redirect = execute(follower, makeRequest(proto::KV_OP_GET));
    }
    EXPECT_EQ(redirect.status(), proto::KV_STATUS_NOT_LEADER);
    EXPECT_EQ(redirect.leader_hint(), leader + 1);
    EXPECT_EQ(execute(leader, makeRequest(proto::KV_OP_GET, "invalid")).status(),
              proto::KV_STATUS_INVALID_REQUEST);
    auto put = makeRequest(proto::KV_OP_PUT, "first");
    auto written = execute(leader, put);
    ASSERT_EQ(written.status(), proto::KV_STATUS_OK);
    EXPECT_GT(written.revision(), 0U);
    auto conflict = execute(leader, makeRequest(proto::KV_OP_CAS, "bad", 0));
    EXPECT_EQ(conflict.status(), proto::KV_STATUS_CONFLICT);
    auto cas = execute(leader, makeRequest(proto::KV_OP_CAS, "second", written.revision()));
    ASSERT_EQ(cas.status(), proto::KV_STATUS_OK);
    EXPECT_GT(cas.revision(), written.revision());
    ASSERT_TRUE(std::filesystem::exists(dirs[leader].file("snapshot.1")));
    stop(leader);
    auto next = findLeader();
    ASSERT_LT(next, 3U);
    start(leader);
    put.set_rpc_id(++serial);
    EXPECT_EQ(execute(next, put).revision(), written.revision());
    EXPECT_EQ(execute(next, makeRequest(proto::KV_OP_GET)).value(), "second");
    EXPECT_EQ(execute(next, makeRequest(proto::KV_OP_DELETE)).status(), proto::KV_STATUS_OK);
    EXPECT_EQ(execute(next, makeRequest(proto::KV_OP_GET)).status(), proto::KV_STATUS_NOT_FOUND);
    for (auto& node : nodes) {
        EXPECT_FALSE(node->failed());
    }
}

TEST_F(NodeCluster, NoMajorityTimesOutThenBoundsUncommittedLog) {
    auto leader = findLeader();
    ASSERT_LT(leader, 3U);
    for (std::size_t i = 0; i < 3; ++i) {
        if (i != leader) {
            stop(i);
        }
    }
    for (int i = 0; i < 2; ++i) {
        EXPECT_EQ(execute(leader, makeRequest(proto::KV_OP_PUT, "pending")).status(),
                  proto::KV_STATUS_TIMEOUT);
    }
    EXPECT_EQ(execute(leader, makeRequest(proto::KV_OP_PUT, "excess")).status(),
              proto::KV_STATUS_BUSY);
}

TEST_F(NodeCluster, CorruptStoragePreventsRestart) {
    stop(0);
    test::writeBytes(dirs[0].file("manifest"), "damaged");
    EXPECT_THROW(start(0), std::runtime_error);
    EXPECT_EQ(test::readBytes(dirs[0].file("manifest")), "damaged");
}

TEST_F(NodeCluster, N02ClientBurstAndSlowConnectionAllowProgress) {
    const auto leader = findLeader();
    ASSERT_LT(leader, 3U);
    tcp::socket slow(io);
    slow.connect(nodes[leader]->clientEndpoint());
    ASSERT_EQ(boost::asio::write(slow, boost::asio::buffer("x", 1)), 1U);
    struct Counts { int done = 0, busy = 0, ok = 0; };
    // 同一业务请求反复重试，每次使用新的连接级编号，避免耗尽去重表。
    auto request = makeRequest(proto::KV_OP_PUT, "burst");
    const auto end = Steady::now() + 900ms;
    int totalBusy = 0;
    do {
        auto counts = std::make_shared<Counts>();
        for (int n = 0; n < 48; ++n) {
            request.set_rpc_id(++serial);
            auto status = clients[leader]->call(request, [counts](auto result) {
                ++counts->done;
                ASSERT_EQ(result.status(), Status::Ok);
                proto::KvResponse response;
                ASSERT_TRUE(response.ParseFromString(result.value().body()));
                counts->busy += response.status() == proto::KV_STATUS_BUSY;
                counts->ok += response.status() == proto::KV_STATUS_OK;
            });
            ASSERT_EQ(status, Status::Ok);
        }
        ASSERT_TRUE(until([&] { return counts->done == 48; }));
        ASSERT_GT(counts->ok, 0);
        ASSERT_EQ(counts->busy + counts->ok, 48);
        totalBusy += counts->busy;
    } while (Steady::now() < end);
    EXPECT_GT(totalBusy, 0);
    EXPECT_EQ(execute(leader, makeRequest(proto::KV_OP_GET)).value(), "burst");
}
}  // namespace
}  // namespace statekv::server
