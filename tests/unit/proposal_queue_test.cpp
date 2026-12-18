#include <gtest/gtest.h>
#include <atomic>
#include <future>
#include <thread>
#include <vector>
#include "raft/proposal_queue.h"

namespace {
using namespace std::chrono_literals;
using namespace statekv;

TEST(ProposalQueue, CountAndBytesIncludeSubmittedWork) {
    ProposalQueue queue({2, 6}, 5s);
    ProposalQueue::Item first, second;
    ASSERT_EQ(queue.submit("1234", {}), Status::Ok);
    ASSERT_TRUE(queue.take(first));
    EXPECT_EQ(queue.submit("123", {}), Status::Busy);
    ASSERT_EQ(queue.submit("5", {}), Status::Ok);
    ASSERT_TRUE(queue.take(second));
    EXPECT_EQ(queue.submit("6", {}), Status::Busy);
    queue.finish(first.id, {});
    EXPECT_EQ(queue.submit("12345", {}), Status::Ok);
}

TEST(ProposalQueue, TimeoutDoesNotReleaseQuotaOrCompleteRetry) {
    std::promise<Status> timed;
    std::atomic<int> calls{0};
    ProposalQueue queue({1, 5}, 200ms);
    ProposalQueue::Item first, retry;
    ASSERT_EQ(queue.submit("same", [&](const ApplyResult& result) {
        ++calls;
        timed.set_value(result.status);
    }), Status::Ok);
    ASSERT_TRUE(queue.take(first));
    auto wait = timed.get_future();
    ASSERT_EQ(wait.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(wait.get(), Status::Timeout);
    EXPECT_EQ(queue.submit("same", {}), Status::Busy);
    queue.finish(first.id, {});
    ASSERT_EQ(queue.submit("same", [&](const ApplyResult& result) {
        EXPECT_EQ(result.status, Status::Conflict);
        ++calls;
    }), Status::Ok);
    ASSERT_TRUE(queue.take(retry));
    EXPECT_NE(first.id, retry.id);
    queue.finish(first.id, {});
    EXPECT_EQ(calls.load(), 1);
    queue.finish(retry.id, {Status::Conflict, {}, 1, 0});
    EXPECT_EQ(calls.load(), 2);
}

TEST(ProposalQueue, UnsubmittedTimeoutCancelsAndRestoresBudget) {
    std::promise<Status> timed;
    ProposalQueue queue({1, 5}, 100ms);
    ASSERT_EQ(queue.submit("stale", [&](const ApplyResult& result) {
        timed.set_value(result.status);
    }), Status::Ok);
    auto wait = timed.get_future();
    ASSERT_EQ(wait.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(wait.get(), Status::Timeout);
    ASSERT_EQ(queue.submit("fresh", {}), Status::Ok);
    ProposalQueue::Item item;
    ASSERT_TRUE(queue.take(item));
    EXPECT_EQ(item.command, "fresh");
    queue.finish(item.id, {});
}

TEST(ProposalQueue, ShutdownAndLateResultsCompleteOnceOutsideLock) {
    std::atomic<int> calls{0};
    ProposalQueue queue({64, 64}, 5s);
    std::vector<ProposalQueue::Attempt> ids;
    for (int i = 0; i < 32; ++i) {
        ASSERT_EQ(queue.submit("x", [&](const ApplyResult&) {
            ++calls;
            queue.finish(0, {});
        }), Status::Ok);
        ProposalQueue::Item item;
        ASSERT_TRUE(queue.take(item));
        ids.push_back(item.id);
    }
    ASSERT_EQ(queue.submit("q", [&](const ApplyResult& r) {
        EXPECT_EQ(r.status, Status::Unavailable);
        ++calls;
    }), Status::Ok);
    std::thread commits([&] {
        for (auto id : ids) {
            queue.finish(id, {});
        }
    });
    queue.close();
    commits.join();
    queue.close();
    EXPECT_EQ(queue.submit("z", {}), Status::Unavailable);
    EXPECT_EQ(calls.load(), 33);
}
}  // namespace
