#include <gtest/gtest.h>
#include <atomic>
#include <future>
#include <stdexcept>
#include <thread>
#include <vector>
#include "raft/group_proposal.h"

namespace {
using namespace std::chrono_literals;
using namespace statekv;

TEST(ProposalQueue, ProposalErrorsPreserveRetryStatus) {
    EXPECT_EQ(statusFromResultCode(nuraft::cmd_result_code::NOT_LEADER), Status::NotLeader);
    EXPECT_EQ(statusFromResultCode(nuraft::cmd_result_code::TIMEOUT), Status::Timeout);
    EXPECT_EQ(statusFromResultCode(nuraft::cmd_result_code::TERM_MISMATCH), Status::Unavailable);
    EXPECT_EQ(statusFromResultCode(nuraft::cmd_result_code::OK), Status::Unavailable);
}

TEST(ProposalQueue, DrainOnlyTakesReadyPrefixAndRetainsQuota) {
    ProposalQueue queue({33, 33}, 5s);
    ProposalQueue::Item first, tail;
    ASSERT_EQ(queue.submit("x", {}), Status::Ok);
    ASSERT_TRUE(queue.take(first));
    EXPECT_TRUE(queue.drainAfter(first).empty());
    for (int i = 0; i < 32; ++i) ASSERT_EQ(queue.submit("x", {}), Status::Ok);
    const auto extra = queue.drainAfter(first);
    ASSERT_EQ(extra.size(), 31u);
    for (std::size_t i = 0; i < extra.size(); ++i) EXPECT_EQ(extra[i].id, first.id + i + 1);
    EXPECT_EQ(queue.submit("x", {}), Status::Busy);
    ASSERT_TRUE(queue.take(tail));
    EXPECT_EQ(tail.id, first.id + 32);
    queue.close();
    EXPECT_TRUE(queue.drainAfter(tail).empty());
}

TEST(ProposalQueue, SeparateReadsShareQuotaAndLeaveWritesAvailable) {
    ProposalQueue queue({3, 12}, 5s, true);
    ASSERT_EQ(queue.submit("get1", {}, "r1"), Status::Ok);
    ASSERT_EQ(queue.submit("w1", {}), Status::Ok);
    ASSERT_EQ(queue.submit("get2", {}, "r2"), Status::Ok);
    EXPECT_EQ(queue.submit("extra", {}), Status::Busy);
    ProposalQueue::Item first;
    std::vector<ProposalQueue::Item> extra;
    ASSERT_TRUE(queue.take(first));
    EXPECT_EQ(first.command, "w1");
    ASSERT_TRUE(queue.takeReads(first, extra));
    EXPECT_EQ(first.command, "r1");
    ASSERT_EQ(extra.size(), 1U);
    EXPECT_EQ(extra.front().command, "r2");
    EXPECT_EQ(queue.submit("extra", {}), Status::Busy);
    queue.finish(extra.front().id, {});
    EXPECT_EQ(queue.submit("extra", {}), Status::Ok);
}

TEST(ProposalQueue, ReadBatchReleasesWireBudgetBeforeCallbacksAndIgnoresLateResults) {
    std::vector<std::string> received;
    ProposalQueue queue({4, 8}, 5s, true);
    auto callback = [&](const ApplyResult& result) {
        received.push_back(result.value);
        if (received.size() == 1) {
            EXPECT_EQ(queue.submit("12345678", {}), Status::Ok);
        }
    };
    ASSERT_EQ(queue.submit("get1", callback, "a"), Status::Ok);
    ASSERT_EQ(queue.submit("get2", callback, "b"), Status::Ok);
    EXPECT_EQ(queue.submit("x", {}), Status::Busy);
    ProposalQueue::Item first;
    std::vector<ProposalQueue::Item> extra;
    ASSERT_TRUE(queue.takeReads(first, extra));
    ASSERT_EQ(extra.size(), 1U);
    const std::vector<ProposalQueue::Attempt> ids{first.id, extra.front().id};
    const std::vector<ApplyResult> results{{Status::Ok, "one", 1}, {Status::Ok, "two", 2}};
    queue.finishReads(ids, results);
    queue.close();
    queue.finishReads(ids, results);
    EXPECT_EQ(received, (std::vector<std::string>{"one", "two"}));
}

TEST(ProposalQueue, ThrowingReadCallbackStillCompletesRemainingBatchOnce) {
    int calls = 0;
    ProposalQueue queue({2, 8}, 5s, true);
    ASSERT_EQ(queue.submit("get1", [&](const auto&) {
        ++calls;
        throw std::runtime_error("callback");
    }, "a"), Status::Ok);
    ASSERT_EQ(queue.submit("get2", [&](const auto& result) {
        ++calls;
        EXPECT_EQ(result.value, "second");
    }, "b"), Status::Ok);
    ProposalQueue::Item first;
    std::vector<ProposalQueue::Item> extra;
    ASSERT_TRUE(queue.takeReads(first, extra));
    ASSERT_EQ(extra.size(), 1U);
    const std::vector<ProposalQueue::Attempt> ids{first.id, extra.front().id};
    const std::vector<ApplyResult> results{{Status::Ok, "first", 1}, {Status::Ok, "second", 2}};
    EXPECT_THROW(queue.finishReads(ids, results), std::runtime_error);
    queue.finishReads(ids, results);
    EXPECT_EQ(calls, 2);
    EXPECT_EQ(queue.submit("12345678", {}), Status::Ok);
}

TEST(ProposalQueue, ExpiredReadDoesNotShiftLaterResults) {
    std::promise<Status> expired;
    std::string received;
    ProposalQueue queue({2, 8}, 200ms, true);
    auto done = expired.get_future();
    ASSERT_EQ(queue.submit("get1", [&](const auto& r) { expired.set_value(r.status); }, "a"), Status::Ok);
    ProposalQueue::Item first, second;
    std::vector<ProposalQueue::Item> extra;
    ASSERT_TRUE(queue.takeReads(first, extra));
    ASSERT_EQ(done.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(done.get(), Status::Timeout);
    ASSERT_EQ(queue.submit("get2", [&](const auto& r) { received = r.value; }, "b"), Status::Ok);
    ASSERT_TRUE(queue.takeReads(second, extra));
    queue.finishReads({first.id, second.id}, {{Status::Ok, "late", 1}, {Status::Ok, "second", 2}});
    EXPECT_EQ(received, "second");
    EXPECT_EQ(queue.submit("12345678", {}), Status::Ok);
}

TEST(ProposalQueue, DrainCountsEveryLengthPrefixAndNeverSkipsOversize) {
    constexpr std::size_t limit = 256 * 1024;
    ProposalQueue queue({8, 4 * limit}, 5s);
    for (std::size_t n : std::vector<std::size_t>{1, limit - 9, 2, limit - 9, limit, 1})
        ASSERT_EQ(queue.submit(std::string(n, 'x'), {}), Status::Ok);
    ProposalQueue::Item first;
    std::vector<ProposalQueue::Item> extra;
    ASSERT_TRUE(queue.take(first, &extra));
    ASSERT_EQ(extra.size(), 1u);
    EXPECT_EQ(extra.front().id, 2u);
    for (unsigned id = 3; id <= 6; ++id) {
        ASSERT_TRUE(queue.take(first, &extra));
        EXPECT_EQ(first.id, id);
        EXPECT_TRUE(extra.empty());
    }
}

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

TEST(ProposalQueue, TimerRearmsWhileExpiredProposalStillHoldsQuota) {
    std::promise<Status> first, second;
    ProposalQueue queue({2, 10}, 100ms, true);
    ASSERT_EQ(queue.submit("write", [&](const ApplyResult& r) { first.set_value(r.status); }), Status::Ok);
    ProposalQueue::Item item;
    ASSERT_TRUE(queue.take(item));
    auto wait = first.get_future();
    ASSERT_EQ(wait.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(wait.get(), Status::Timeout);
    ASSERT_EQ(queue.submit("read", [&](const ApplyResult& r) { second.set_value(r.status); }, "k"),
              Status::Ok);
    wait = second.get_future();
    ASSERT_EQ(wait.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(wait.get(), Status::Timeout);
    queue.finish(item.id, {});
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

TEST(ProposalQueue, BatchMatchesTermAndIndexBeforeReturningIndividualResults) {
    std::vector<ApplyResult> results;
    ProposalQueue queue({3, 3}, 5s);
    std::vector<ProposalQueue::Attempt> ids;
    for (int i = 0; i < 3; ++i) {
        ASSERT_EQ(queue.submit("x", [&](const ApplyResult& r) {
            results.push_back(r);
            queue.finish(0, {});  // 回调必须在锁外执行。
        }), Status::Ok);
        ProposalQueue::Item item;
        ASSERT_TRUE(queue.take(item));
        ids.push_back(item.id);
        ASSERT_TRUE(queue.bind(item.id, 7, 11 + i));
    }
    EXPECT_FALSE(queue.bind(ids[0], 7, 14));
    queue.recordApplied(8, 11, {Status::Ok, "overwritten", 11, 0});
    queue.recordApplied(7, 13, {Status::Ok, "value", 11, 0});
    queue.recordApplied(7, 12, {Status::Conflict, {}, 11, 0});
    queue.recordApplied(7, 11, {Status::Ok, {}, 11, 0});
    queue.recordApplied(7, 11, {Status::Ok, "duplicate", 11, 0});
    EXPECT_TRUE(results.empty());
    queue.finishBatch(ids, Status::Ok);
    queue.finishBatch(ids, Status::NotLeader);
    ASSERT_EQ(results.size(), 3U);
    EXPECT_EQ(results[0].status, Status::Ok);
    EXPECT_TRUE(results[0].value.empty());
    EXPECT_EQ(results[1].status, Status::Conflict);
    EXPECT_EQ(results[1].revision, 11U);
    EXPECT_EQ(results[2].value, "value");
    EXPECT_EQ(queue.submit("abc", {}), Status::Ok);
}

TEST(ProposalQueue, ReplacedLogAndPartialRejectionCannotLeakResults) {
    std::vector<Status> results;
    ProposalQueue queue({3, 3}, 5s);
    ProposalQueue::Item a, b, c;
    for (auto* item : {&a, &b, &c}) {
        ASSERT_EQ(queue.submit("x", [&](const ApplyResult& r) { results.push_back(r.status); }),
                  Status::Ok);
        ASSERT_TRUE(queue.take(*item));
    }
    ASSERT_TRUE(queue.bind(a.id, 1, 9));
    EXPECT_FALSE(queue.bind(b.id, 1, 9));
    ASSERT_TRUE(queue.bind(b.id, 2, 9));
    queue.recordApplied(2, 9, {Status::Conflict, {}, 5, 0});
    queue.finishBatch({a.id}, Status::Ok);
    queue.finishBatch({b.id}, Status::Ok);
    queue.finishBatch({c.id}, Status::NotLeader);
    EXPECT_EQ(results, (std::vector<Status>{Status::Unavailable, Status::Conflict, Status::NotLeader}));
    EXPECT_EQ(queue.submit("abc", {}), Status::Ok);
}

TEST(ProposalQueue, BatchTimeoutKeepsQuotaUntilTailAndCloseIgnoresLateApply) {
    std::promise<Status> timed;
    std::atomic<int> calls{0};
    ProposalQueue queue({1, 1}, 200ms);
    ASSERT_EQ(queue.submit("x", [&](const ApplyResult& r) {
        ++calls;
        timed.set_value(r.status);
    }), Status::Ok);
    ProposalQueue::Item item;
    ASSERT_TRUE(queue.take(item));
    ASSERT_TRUE(queue.bind(item.id, 2, 8));
    auto wait = timed.get_future();
    ASSERT_EQ(wait.wait_for(3s), std::future_status::ready);
    EXPECT_EQ(wait.get(), Status::Timeout);
    EXPECT_EQ(queue.submit("x", {}), Status::Busy);
    queue.recordApplied(2, 8, {});
    queue.finishBatch({item.id}, Status::Ok);
    ASSERT_EQ(queue.submit("x", [&](const ApplyResult& r) {
        EXPECT_EQ(r.status, Status::Unavailable);
        ++calls;
    }), Status::Ok);
    ASSERT_TRUE(queue.take(item));
    ASSERT_TRUE(queue.bind(item.id, 3, 9));
    queue.close();
    queue.recordApplied(3, 9, {});
    queue.finishBatch({item.id}, Status::Ok);
    EXPECT_EQ(calls.load(), 2);
}

TEST(ProposalQueue, RejectionWinsOverCachedApplyAndLateCallbackCannotClaimRetry) {
    std::vector<Status> results;
    ProposalQueue queue({1, 1}, 5s);
    ProposalQueue::Item item;
    auto submit = [&] {
        return queue.submit("x", [&](const ApplyResult& r) { results.push_back(r.status); });
    };
    ASSERT_EQ(submit(), Status::Ok);
    ASSERT_TRUE(queue.take(item));
    const auto old = item.id;
    ASSERT_TRUE(queue.bind(old, 7, 16));
    queue.recordApplied(7, 16, {});
    queue.finishBatch({old}, Status::NotLeader);
    ASSERT_EQ(submit(), Status::Ok);
    ASSERT_TRUE(queue.take(item));
    ASSERT_TRUE(queue.bind(item.id, 8, 16));
    queue.finishBatch({old}, Status::Ok);
    queue.recordApplied(7, 16, {});
    queue.recordApplied(8, 16, {Status::Conflict, {}, 12, 0});
    queue.finishBatch({item.id}, Status::Ok);
    EXPECT_EQ(results, (std::vector<Status>{Status::NotLeader, Status::Conflict}));
}

TEST(ProposalQueue, ApplyAndBatchCompletionRaceWithShutdown) {
    std::atomic<int> calls{0};
    ProposalQueue queue({32, 32}, 5s);
    std::vector<ProposalQueue::Attempt> ids;
    for (Index i = 1; i <= 32; ++i) {
        ASSERT_EQ(queue.submit("x", [&, i](const ApplyResult& r) {
            if (r.status == Status::Ok) {
                EXPECT_EQ(r.revision, i);
            } else {
                EXPECT_EQ(r.status, Status::Unavailable);
            }
            ++calls;
        }), Status::Ok);
        ProposalQueue::Item item;
        ASSERT_TRUE(queue.take(item));
        ASSERT_TRUE(queue.bind(item.id, 9, i));
        ids.push_back(item.id);
    }
    std::thread apply([&] {
        for (Index i = 1; i <= 32; ++i) queue.recordApplied(9, i, {Status::Ok, {}, i, 0});
    });
    std::thread tail([&] { queue.finishBatch(ids, Status::Ok); });
    queue.close();
    tail.join();
    apply.join();
    EXPECT_EQ(calls.load(), 32);
}
}  // namespace
