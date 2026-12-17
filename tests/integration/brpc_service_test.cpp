/**
 * @file brpc_service_test.cpp
 * @brief 验证 brpc 入口的请求校验、重试、并发 CAS、响应丢失与关停排空。
 *
 * brpc 的全局 worker 线程在进程内持续存在，且第三方库未做 TSan 插桩。
 * 每个用例需在独立进程中运行（CTest 按 --gtest_filter 逐项注册），
 * 并在启动服务前构造客户端响应对象，避免工具把 brpc 内部同步误报为数据竞争。
 */

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <brpc/channel.h>
#include <brpc/controller.h>
#include <brpc/server.h>

#include "kv.pb.h"
#include "statekv/kv/state_machine.h"
#include "statekv/rpc/brpc_service.h"
#include "statekv/service/kv_service.h"
#include "support/blocking_gate.h"
#include "support/temp_dir.h"

namespace {

using statekv::BrpcKvService;
using statekv::KVService;
using statekv::KVStateMachine;
using statekv::ServiceOptions;
using statekv::Status;
using statekv::test::BlockingGate;
using statekv::test::TempDir;
using statekv::v4::KvRequest;
using statekv::v4::KvResponse;

KvRequest MakeRead(const std::string& key, std::uint64_t request_id = 0) {
    KvRequest request;
    request.set_op(KvRequest::OP_GET);
    request.set_key(key);
    request.set_request_id(request_id);
    return request;
}

KvRequest MakeMutate(KvRequest::Op op, const std::string& key, const std::string& value,
                     const std::string& client_id, std::uint64_t request_id,
                     std::uint64_t expected_revision = 0) {
    KvRequest request;
    request.set_op(op);
    request.set_key(key);
    request.set_value(value);
    request.set_client_id(client_id);
    request.set_request_id(request_id);
    request.set_expected_revision(expected_revision);
    return request;
}

struct RpcOutcome {
    bool failed = false;
    std::string error;
    KvResponse response;
};

/// 每个调用独立持有 controller、请求、响应和 stub，等待 Run 后再读取结果。
class ClientCall final : public google::protobuf::Closure {
public:
    ClientCall() = default;

    void start(brpc::Channel& channel, bool read, const KvRequest& request,
               int timeout_ms = 0) {
        read_ = read;
        request_ = request;
        if (timeout_ms > 0) {
            controller_.set_timeout_ms(timeout_ms);
        }
        stub_ = std::make_unique<statekv::v4::KVService_Stub>(&channel);
        if (read_) {
            stub_->Read(&controller_, &request_, &response_, this);
        } else {
            stub_->Mutate(&controller_, &request_, &response_, this);
        }
    }

    void Run() override { finished_.set_value(); }

    RpcOutcome wait() {
        ready_.get();
        brpc::Join(controller_.call_id());
        RpcOutcome outcome;
        outcome.failed = controller_.Failed();
        outcome.error = controller_.ErrorText();
        outcome.response = response_;
        return outcome;
    }

private:
    brpc::Controller controller_;
    KvRequest request_;
    KvResponse response_;
    std::unique_ptr<statekv::v4::KVService_Stub> stub_;
    bool read_ = false;
    std::promise<void> finished_;
    std::future<void> ready_ = finished_.get_future();
};

using CallPtr = std::unique_ptr<ClientCall>;

std::vector<CallPtr> MakeCalls(std::size_t count) {
    std::vector<CallPtr> calls;
    calls.reserve(count);
    for (std::size_t index = 0; index < count; ++index) {
        calls.push_back(std::make_unique<ClientCall>());
    }
    return calls;
}

RpcOutcome Invoke(ClientCall& call, brpc::Channel& channel, bool read, const KvRequest& request,
                  int timeout_ms = 0) {
    call.start(channel, read, request, timeout_ms);
    return call.wait();
}

class ServiceEnv {
public:
    explicit ServiceEnv(std::function<Status()> before_batch_write = {},
                        ServiceOptions options = ServiceOptions{}) {
        KVStateMachine::Options machine_options;
        machine_options.db_path = dir_.path();
        machine_options.before_batch_write = std::move(before_batch_write);
        auto opened = KVStateMachine::open(std::move(machine_options));
        if (opened.status() != Status::Ok) {
            throw std::runtime_error("open state machine failed");
        }
        machine_ = std::move(opened).value();
        service_ = std::make_unique<KVService>(*machine_, options);
        adapter_ = std::make_unique<BrpcKvService>(*service_);

        brpc::ServerOptions server_options;
        server_options.has_builtin_services = false;
        if (server_.AddService(adapter_.get(), brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
            throw std::runtime_error("add service failed");
        }
        if (server_.Start("127.0.0.1:0", &server_options) != 0) {
            throw std::runtime_error("start server failed");
        }

        brpc::ChannelOptions channel_options;
        channel_options.max_retry = 0;
        channel_options.timeout_ms = 3000;
        if (channel_.Init(server_.listen_address(), &channel_options) != 0) {
            throw std::runtime_error("init channel failed");
        }
    }

    ~ServiceEnv() { Shutdown(); }
    ServiceEnv(const ServiceEnv&) = delete;
    ServiceEnv& operator=(const ServiceEnv&) = delete;

    void Shutdown() {
        if (shutdown_) {
            return;
        }
        shutdown_ = true;
        server_.Stop(0);
        service_->stop();
        server_.Join();
        machine_.reset();
    }

    brpc::Channel& channel() { return channel_; }
    auto address() const { return server_.listen_address(); }

private:
    TempDir dir_;
    std::unique_ptr<KVStateMachine> machine_;
    std::unique_ptr<KVService> service_;
    std::unique_ptr<BrpcKvService> adapter_;
    brpc::Server server_;
    brpc::Channel channel_;
    bool shutdown_ = false;
};

TEST(BrpcServiceTest, PutGetCasDeleteThroughRpc) {
    auto calls = MakeCalls(6);
    ServiceEnv env;

    auto put = Invoke(*calls[0], env.channel(), false,
                      MakeMutate(KvRequest::OP_PUT, "k", "v1", "c1", 1));
    ASSERT_FALSE(put.failed) << put.error;
    ASSERT_EQ(put.response.status(), KvResponse::OK);
    EXPECT_EQ(put.response.revision(), 1U);

    auto get = Invoke(*calls[1], env.channel(), true, MakeRead("k"));
    ASSERT_FALSE(get.failed) << get.error;
    ASSERT_EQ(get.response.status(), KvResponse::OK);
    EXPECT_EQ(get.response.value(), "v1");
    EXPECT_EQ(get.response.revision(), 1U);

    const auto cas_request = MakeMutate(KvRequest::OP_CAS, "k", "v2", "c1", 2, 1);
    auto cas = Invoke(*calls[2], env.channel(), false, cas_request);
    ASSERT_FALSE(cas.failed) << cas.error;
    ASSERT_EQ(cas.response.status(), KvResponse::OK);
    EXPECT_EQ(cas.response.revision(), 3U);

    auto retry = Invoke(*calls[3], env.channel(), false, cas_request);
    ASSERT_FALSE(retry.failed) << retry.error;
    ASSERT_EQ(retry.response.status(), KvResponse::OK);
    EXPECT_EQ(retry.response.revision(), 3U);

    auto del = Invoke(*calls[4], env.channel(), false,
                      MakeMutate(KvRequest::OP_DELETE, "k", "", "c1", 3));
    ASSERT_FALSE(del.failed) << del.error;
    ASSERT_EQ(del.response.status(), KvResponse::OK);
    EXPECT_EQ(del.response.revision(), 5U);

    get = Invoke(*calls[5], env.channel(), true, MakeRead("k"));
    ASSERT_FALSE(get.failed) << get.error;
    EXPECT_EQ(get.response.status(), KvResponse::NOT_FOUND);
}

TEST(BrpcServiceTest, RejectsInvalidRequestsWithoutApplyingThem) {
    auto calls = MakeCalls(11);
    ServiceEnv env;

    auto outcome = Invoke(*calls[0], env.channel(), true,
                          MakeMutate(KvRequest::OP_PUT, "k", "v", "c", 1));
    ASSERT_FALSE(outcome.failed);
    EXPECT_EQ(outcome.response.status(), KvResponse::INVALID);

    outcome = Invoke(*calls[1], env.channel(), true, MakeRead("k", 1));
    ASSERT_FALSE(outcome.failed);
    EXPECT_EQ(outcome.response.status(), KvResponse::INVALID);

    outcome = Invoke(*calls[2], env.channel(), false, MakeRead("k"));
    ASSERT_FALSE(outcome.failed);
    EXPECT_EQ(outcome.response.status(), KvResponse::INVALID);

    outcome = Invoke(*calls[3], env.channel(), false,
                     MakeMutate(KvRequest::OP_PUT, "k", "v", "", 1));
    ASSERT_FALSE(outcome.failed);
    EXPECT_EQ(outcome.response.status(), KvResponse::INVALID);

    outcome = Invoke(*calls[4], env.channel(), false,
                     MakeMutate(KvRequest::OP_PUT, "k", "v", "c", 0));
    ASSERT_FALSE(outcome.failed);
    EXPECT_EQ(outcome.response.status(), KvResponse::INVALID);

    KvRequest unspecified;
    unspecified.set_op(KvRequest::OP_UNSPECIFIED);
    unspecified.set_key("k");
    unspecified.set_client_id("c");
    unspecified.set_request_id(1);
    outcome = Invoke(*calls[5], env.channel(), false, unspecified);
    ASSERT_FALSE(outcome.failed);
    EXPECT_EQ(outcome.response.status(), KvResponse::INVALID);

    outcome = Invoke(*calls[6], env.channel(), false,
                     MakeMutate(KvRequest::OP_PUT, "", "v", "c", 1));
    ASSERT_FALSE(outcome.failed);
    EXPECT_EQ(outcome.response.status(), KvResponse::INVALID);

    outcome = Invoke(*calls[7], env.channel(), false,
                     MakeMutate(KvRequest::OP_PUT, std::string(257, 'k'), "v", "c", 1));
    ASSERT_FALSE(outcome.failed);
    EXPECT_EQ(outcome.response.status(), KvResponse::INVALID);

    outcome = Invoke(*calls[8], env.channel(), false,
                     MakeMutate(KvRequest::OP_PUT, "k", std::string(64U * 1024U + 1, 'v'), "c", 1));
    ASSERT_FALSE(outcome.failed);
    EXPECT_EQ(outcome.response.status(), KvResponse::INVALID);

    outcome = Invoke(*calls[9], env.channel(), false,
                     MakeMutate(KvRequest::OP_PUT, "k", "v", std::string(129, 'c'), 1));
    ASSERT_FALSE(outcome.failed);
    EXPECT_EQ(outcome.response.status(), KvResponse::INVALID);

    // 非法请求不占用日志索引，首个合法写仍是 revision 1。
    auto put = Invoke(*calls[10], env.channel(), false,
                      MakeMutate(KvRequest::OP_PUT, "k", "v", std::string(128, 'c'), 1));
    ASSERT_FALSE(put.failed);
    ASSERT_EQ(put.response.status(), KvResponse::OK);
    EXPECT_EQ(put.response.revision(), 1U);
}

TEST(BrpcServiceTest, ResponseLossRetryReturnsOriginalRevision) {
    auto calls = MakeCalls(3);
    auto gate = std::make_shared<BlockingGate>();
    ServiceEnv env([gate] { return gate->beforeWrite(); });
    const auto request = MakeMutate(KvRequest::OP_PUT, "k", "v", "c", 1);

    calls[0]->start(env.channel(), false, request, 200);
    gate->waitEntered();
    const auto lost = calls[0]->wait();
    ASSERT_TRUE(lost.failed);

    gate->open();
    auto retry = Invoke(*calls[1], env.channel(), false, request);
    ASSERT_FALSE(retry.failed) << retry.error;
    ASSERT_EQ(retry.response.status(), KvResponse::OK);
    EXPECT_EQ(retry.response.revision(), 1U);

    auto get = Invoke(*calls[2], env.channel(), true, MakeRead("k"));
    ASSERT_FALSE(get.failed) << get.error;
    ASSERT_EQ(get.response.status(), KvResponse::OK);
    EXPECT_EQ(get.response.value(), "v");
    EXPECT_EQ(get.response.revision(), 1U);
}

TEST(BrpcServiceTest, ConcurrentCasHasSingleWinner) {
    constexpr int kClients = 8;
    auto calls = MakeCalls(1 + kClients + 1);
    ServiceEnv env;

    auto setup = Invoke(*calls[0], env.channel(), false,
                        MakeMutate(KvRequest::OP_PUT, "k", "base", "setup", 1));
    ASSERT_FALSE(setup.failed) << setup.error;
    ASSERT_EQ(setup.response.status(), KvResponse::OK);
    ASSERT_EQ(setup.response.revision(), 1U);

    const auto address = env.address();
    std::vector<RpcOutcome> outcomes(kClients);
    std::vector<std::string> values(kClients);
    for (int i = 0; i < kClients; ++i) {
        values[i] = "value" + std::to_string(i);
    }

    std::vector<std::thread> threads;
    threads.reserve(kClients);
    for (int i = 0; i < kClients; ++i) {
        threads.emplace_back([&, i] {
            brpc::Channel channel;
            brpc::ChannelOptions options;
            options.max_retry = 0;
            options.timeout_ms = 5000;
            if (channel.Init(address, &options) != 0) {
                outcomes[i].failed = true;
                outcomes[i].error = "channel init failed";
                return;
            }
            outcomes[i] = Invoke(*calls[1 + i], channel, false,
                                 MakeMutate(KvRequest::OP_CAS, "k", values[i],
                                            "c" + std::to_string(i), 1, 1));
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    int winners = 0;
    int winner = -1;
    for (int i = 0; i < kClients; ++i) {
        ASSERT_FALSE(outcomes[i].failed) << outcomes[i].error;
        if (outcomes[i].response.status() == KvResponse::OK) {
            ++winners;
            winner = i;
        } else {
            EXPECT_EQ(outcomes[i].response.status(), KvResponse::CONFLICT);
        }
        EXPECT_EQ(outcomes[i].response.revision(), 2U);
    }
    ASSERT_EQ(winners, 1);
    ASSERT_GE(winner, 0);

    auto get = Invoke(*calls[1 + kClients], env.channel(), true, MakeRead("k"));
    ASSERT_FALSE(get.failed) << get.error;
    ASSERT_EQ(get.response.status(), KvResponse::OK);
    EXPECT_EQ(get.response.value(), values[winner]);
    EXPECT_EQ(get.response.revision(), 2U);
}

TEST(BrpcServiceTest, QueueCapacityZeroReturnsBusy) {
    auto calls = MakeCalls(2);
    ServiceEnv env({}, ServiceOptions{0, 0});

    auto outcome = Invoke(*calls[0], env.channel(), false,
                          MakeMutate(KvRequest::OP_PUT, "k", "v", "c", 1));
    ASSERT_FALSE(outcome.failed);
    EXPECT_EQ(outcome.response.status(), KvResponse::BUSY);

    outcome = Invoke(*calls[1], env.channel(), false,
                     MakeMutate(KvRequest::OP_PUT, "k", "v", "", 1));
    ASSERT_FALSE(outcome.failed);
    EXPECT_EQ(outcome.response.status(), KvResponse::INVALID);
}

TEST(BrpcServiceTest, ShutdownDrainsInFlightRpc) {
    auto calls = MakeCalls(1);
    auto gate = std::make_shared<BlockingGate>();
    ServiceEnv env([gate] { return gate->beforeWrite(); });

    calls[0]->start(env.channel(), false, MakeMutate(KvRequest::OP_PUT, "k", "v", "c", 1));
    gate->waitEntered();
    gate->open();

    env.Shutdown();
    const auto outcome = calls[0]->wait();
    ASSERT_FALSE(outcome.failed) << outcome.error;
    ASSERT_EQ(outcome.response.status(), KvResponse::OK);
    EXPECT_EQ(outcome.response.revision(), 1U);
}

TEST(BrpcServiceTest, StorageFailureClosesAdmission) {
    auto calls = MakeCalls(2);
    int writes = 0;
    ServiceEnv env([&] { return ++writes == 1 ? Status::Unavailable : Status::Ok; });
    for (auto& call : calls) {
        auto outcome = Invoke(*call, env.channel(), false,
                              MakeMutate(KvRequest::OP_PUT, "k", "v", "c", 1));
        ASSERT_FALSE(outcome.failed);
        EXPECT_EQ(outcome.response.status(), KvResponse::UNAVAILABLE);
    }
}

}  // namespace
