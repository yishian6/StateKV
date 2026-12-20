/**
 * @file kv_service_test.cpp
 * @brief 验证服务核心的有界队列、排空关停与内部错误传递。
 */

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "command.pb.h"
#include "statekv/kv/state_machine.h"
#include "statekv/service/kv_service.h"
#include "support/blocking_gate.h"
#include "support/temp_dir.h"

namespace {

using statekv::ApplyResult;
using statekv::KVService;
using statekv::KVStateMachine;
using statekv::ServiceOptions;
using statekv::Status;
using statekv::SubmitOutcome;
using statekv::test::BlockingGate;
using statekv::test::TempDir;
using statekv::v4::Command;

std::string Encode(const Command& command) {
    std::string bytes;
    if (!command.SerializeToString(&bytes)) {
        throw std::runtime_error("serialize command failed");
    }
    return bytes;
}

Command MakeCommand(Command::Op op, std::string key = {}, std::string value = {},
                    std::string client_id = {}, std::uint64_t request_id = 0) {
    Command command;
    command.set_format_version(1);
    command.set_op(op);
    command.set_key(std::move(key));
    command.set_value(std::move(value));
    command.set_client_id(std::move(client_id));
    command.set_request_id(request_id);
    return command;
}

std::unique_ptr<KVStateMachine> Open(const std::string& path,
                                     std::function<Status()> before_batch_write = {}) {
    KVStateMachine::Options options;
    options.db_path = path;
    options.before_batch_write = std::move(before_batch_write);
    auto opened = KVStateMachine::open(std::move(options));
    if (opened.status() != Status::Ok) {
        throw std::runtime_error("open state machine failed");
    }
    return std::move(opened).value();
}

TEST(KvServiceTest, StopDrainsQueueAndCompletesEveryRequestOnce) {
    TempDir dir;
    auto machine = Open(dir.path());
    KVService service(*machine, ServiceOptions{8, 1U << 20});

    std::vector<ApplyResult> results(3);
    std::atomic<int> calls{0};
    for (std::uint64_t index = 0; index < 3; ++index) {
        const std::string key = "k" + std::to_string(index);
        ASSERT_EQ(service.trySubmit(
            Encode(MakeCommand(Command::OP_PUT, key, "v", "c" + std::to_string(index), 1)),
            [&results, &calls, index](const ApplyResult& result) {
                results[index] = result;
                calls.fetch_add(1, std::memory_order_relaxed);
            }).status, Status::Ok);
    }

    service.stop();
    service.stop();

    EXPECT_FALSE(service.hasFatalError());
    EXPECT_EQ(calls.load(), 3);
    for (std::uint64_t index = 0; index < 3; ++index) {
        EXPECT_EQ(results[index].status, Status::Ok);
        EXPECT_EQ(results[index].revision, index + 1);
    }
    EXPECT_EQ(machine->appliedIndex(), 3U);

    EXPECT_EQ(service.trySubmit(Encode(MakeCommand(Command::OP_GET, "k0")), {}).status,
              Status::Unavailable);
}

TEST(KvServiceTest, RejectsWhenQueueIsFullAndRecoversAfterStop) {
    TempDir dir;
    auto gate = std::make_shared<BlockingGate>();
    auto machine = Open(dir.path(), [gate] { return gate->beforeWrite(); });
    KVService service(*machine, ServiceOptions{1, 1U << 20});

    std::vector<ApplyResult> results(2);
    ASSERT_EQ(service.trySubmit(
        Encode(MakeCommand(Command::OP_PUT, "k1", "v1", "c1", 1)),
        [&results](const ApplyResult& result) { results[0] = result; }).status, Status::Ok);
    gate->waitEntered();

    ASSERT_EQ(service.trySubmit(
        Encode(MakeCommand(Command::OP_PUT, "k2", "v2", "c2", 1)),
        [&results](const ApplyResult& result) { results[1] = result; }).status, Status::Ok);

    std::atomic<int> rejected_calls{0};
    const SubmitOutcome accepted = service.trySubmit(
        Encode(MakeCommand(Command::OP_PUT, "k3", "v3", "c3", 1)),
        [&rejected_calls](const ApplyResult&) { rejected_calls.fetch_add(1); });
    EXPECT_EQ(accepted.status, Status::Busy);

    gate->open();
    service.stop();

    EXPECT_EQ(rejected_calls.load(), 0);
    EXPECT_EQ(results[0].status, Status::Ok);
    EXPECT_EQ(results[0].revision, 1U);
    EXPECT_EQ(results[1].status, Status::Ok);
    EXPECT_EQ(results[1].revision, 2U);
    EXPECT_EQ(machine->appliedIndex(), 2U);
}

TEST(KvServiceTest, InternalApplyErrorIsReturnedToCompletion) {
    TempDir dir;
    auto machine = Open(dir.path());
    KVService service(*machine, ServiceOptions{4, 1U << 20});

    std::vector<ApplyResult> results(1);
    ASSERT_EQ(service.trySubmit("not-a-command",
                                  [&results](const ApplyResult& result) {
                                      results[0] = result;
                                  }).status, Status::Ok);
    service.stop();

    EXPECT_EQ(results[0].status, Status::Corruption);
    EXPECT_EQ(machine->appliedIndex(), 0U);
    EXPECT_TRUE(service.hasFatalError());
}

TEST(KvServiceTest, FailedApplyStopsQueueBeforeCompletingCaller) {
    TempDir dir;
    BlockingGate gate;
    int writes = 0;
    auto machine = Open(dir.path(), [&] {
        ++writes;
        gate.beforeWrite();
        return writes == 1 ? Status::Unavailable : Status::Ok;
    });
    std::vector<Status> results;
    KVService service(*machine, {});
    const auto command = Encode(MakeCommand(Command::OP_PUT, "k", "v", "c", 1));
    ASSERT_EQ(service.trySubmit(command, [&](const ApplyResult& result) {
        results.push_back(result.status);
        EXPECT_EQ(service.trySubmit(command, {}).status, Status::Unavailable);
    }).status, Status::Ok);
    gate.waitEntered();
    EXPECT_EQ(service.trySubmit(command, [&](const ApplyResult& result) {
        results.push_back(result.status);
    }).status, Status::Ok);
    gate.open();
    service.stop();
    EXPECT_TRUE(service.hasFatalError());
    EXPECT_EQ(results, (std::vector<Status>{Status::Unavailable, Status::Unavailable}));
    EXPECT_EQ(writes, 1);
    EXPECT_EQ(machine->appliedIndex(), 0U);
}

}  // namespace
