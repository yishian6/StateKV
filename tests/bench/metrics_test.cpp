#include <gtest/gtest.h>
#include <thread>
#include "metrics.h"
#include "retry.h"

namespace bench {
TEST(Metrics, StartAndCompletionWindowsDiffer) {
    Metrics m(2);
    m.finish(-100, 0, false, true, {});
    m.finish(999999, 1000000, true, true, {});
    m.finish(1999999, 2000000, true, true, {});
    Second exhausted;
    exhausted.retries = 2;
    exhausted.redirects = 1;
    exhausted.timeout = exhausted.unknown = 1;
    m.finish(1000000, 3000000, true, false, exhausted);
    EXPECT_EQ(1, m.seconds[0].started);
    EXPECT_EQ(1, m.seconds[0].completed_ok);
    EXPECT_EQ(2, m.seconds[1].started);
    EXPECT_EQ(1, m.seconds[1].completed_ok);
    EXPECT_EQ(1, m.seconds[1].failed);
    EXPECT_EQ(1, m.seconds[1].unknown);
    EXPECT_EQ(1, m.seconds[1].timeout);
    EXPECT_EQ(2, m.seconds[1].retries);
    EXPECT_EQ(1, m.seconds[1].redirects);
    EXPECT_EQ(0, m.latency[0].data->total_count);
    EXPECT_EQ(3, m.latency[2].data->total_count);
    EXPECT_EQ(2, m.latency[3].data->total_count);
    EXPECT_GE(m.latency[2].percentile(99), 2000000);
    EXPECT_EQ(1, m.latency[3].percentile(99));
}

TEST(Metrics, MergeRawCountsAcrossIndependentWorkers) {
    Metrics a(1), b(1);
    std::thread worker([&a] {
        for (int i = 0; i < 1000; ++i) a.finish(i, i+10, false, true, {});
    });
    b.finish(0, 900000, false, true, {});
    worker.join();
    b.merge(a);
    EXPECT_EQ(1001, b.seconds[0].completed_ok);
    EXPECT_EQ(10, b.latency[1].percentile(99));
    EXPECT_GE(b.latency[1].percentile(100), 900000);
    auto bytes = b.latency[1].encoded();
    hdr_histogram* decoded = nullptr;
    ASSERT_EQ(0, hdr_log_decode(&decoded, bytes.data(), bytes.size()));
    std::unique_ptr<hdr_histogram, decltype(&hdr_close)> owner(decoded, hdr_close);
    EXPECT_EQ(1001, decoded->total_count);
}

TEST(Metrics, EmptyAndOutOfRange) {
    Histogram h;
    EXPECT_EQ(0, h.percentile(99));
    EXPECT_THROW(h.record(-1), std::runtime_error);
    EXPECT_THROW(h.record(60000001), std::runtime_error);
    EXPECT_EQ(0, h.data->total_count);
}
} // namespace bench

TEST(RetryRoute, FreshHintIsImmediateAndCyclesBackOffWithinBudget) {
    const auto fresh = bench::redirect(0, 3, 1, 0, 2000000);
    EXPECT_EQ(fresh.node, 2);
    EXPECT_EQ(fresh.delay_us, 0);
    EXPECT_EQ(bench::redirect(0, 0, 1, 0, 2000000).delay_us, 5000);
    const auto cycle = bench::redirect(2, 1, 5, 1, 2000000);
    EXPECT_EQ(cycle.node, 1);
    EXPECT_EQ(cycle.delay_us, 10000);
    EXPECT_EQ(bench::redirect(1, 2, 2, 1, 137).delay_us, 137);
    EXPECT_EQ(bench::redirect(1, 4, 2, 99, -1).delay_us, 0);
}
