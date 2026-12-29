// Closed-loop WAL benchmark. One producer, up to 32 outstanding records.
#include <charconv>
#include <chrono>
#include <deque>
#include <filesystem>
#include <iostream>
#include <string_view>
#include "metrics.h"
#include "wal/group_commit.h"

namespace {
using namespace statekv;
using Clock = std::chrono::steady_clock;
using Micros = std::chrono::microseconds;

struct SyncStats {
    bench::Histogram latency;
    std::size_t count = 0;
};
// Only the writer updates this between thread creation and join.
SyncStats* measured = nullptr;

SegmentedWal::Options options(const std::filesystem::path& path) {
    SegmentedWal::Options o;
    o.directory = path.string();
    o.cluster_id = "wal-bench";
    o.node_id = 1;
    return o;
}

WalEntry record(Index index) {
    auto payload = std::to_string(index);
    payload.resize(256, static_cast<char>(index % 251));
    return {1, 1, std::move(payload)};
}

void run(const std::filesystem::path& path, std::size_t limit, Index count) {
    auto opened = SegmentedWal::open(options(path));
    if (opened.status() != Status::Ok) throw std::runtime_error("open");
    SyncStats sync;
    bench::Histogram observed;
    measured = &sync;
    GroupCommitWriter writer(std::move(opened).value(), limit);
    struct Request {
        Clock::time_point begin;
        std::future<StatusOr<Index>> reply;
    };
    std::deque<Request> pending;
    const auto start = Clock::now();
    Index submitted = 0;
    for (Index i = 1; i <= count; ++i) {
        while (submitted < count && pending.size() < 32) {
            auto entry = record(++submitted);
            pending.push_back({Clock::now(), writer.submit(std::move(entry))});
        }
        auto& req = pending.front();
        const auto result = req.reply.get();
        if (result.status() != Status::Ok || result.value() != i)
            throw std::runtime_error("incorrect reply");
        observed.record(std::chrono::duration_cast<Micros>(Clock::now() - req.begin).count());
        pending.pop_front();
    }
    const double seconds = std::chrono::duration<double>(Clock::now() - start).count();
    writer.close();
    measured = nullptr;
    if (!sync.count) throw std::runtime_error("missing sync samples");
    std::cout << limit << ',' << count << ',' << count / seconds << ',' << sync.count << ','
              << sync.count / seconds << ',' << static_cast<double>(count) / sync.count << ','
              << sync.latency.percentile(50) << ',' << sync.latency.percentile(99) << ','
              << observed.percentile(50) << ',' << observed.percentile(99) << std::endl;
}
}  // namespace

extern "C" int __real_fdatasync(int);
extern "C" int __wrap_fdatasync(int fd) {
    const auto start = Clock::now();
    const int rc = __real_fdatasync(fd);
    if (rc == 0 && measured) {
        ++measured->count;
        measured->latency.record(std::chrono::duration_cast<Micros>(Clock::now() - start).count());
    }
    return rc;
}

int main(int argc, char** argv) try {
    if (argc != 3) throw std::invalid_argument("usage: wal_bench NEW_DIR RECORDS");
    const std::string_view arg(argv[2]);
    Index count = 0;
    const auto parsed = std::from_chars(arg.begin(), arg.end(), count);
    if (parsed.ec != std::errc{} || parsed.ptr != arg.end() || !count || count > 10000000)
        throw std::invalid_argument("expected 1..10000000 records");
    const std::filesystem::path root(argv[1]);
    if (!std::filesystem::create_directory(root)) throw std::runtime_error("directory exists");
    std::cout << "limit,records,entries_sec,syncs,syncs_sec,entries_sync,sync_p50_us,"
                 "sync_p99_us,observed_p50_us,observed_p99_us\n";
    for (const auto limit : {1, 8, 32}) {
        const auto path = root / std::to_string(limit);
        run(path, limit, count);
        auto reboot = SegmentedWal::open(options(path));
        if (reboot.status() != Status::Ok || reboot.value()->nextIndex() != count + 1)
            throw std::runtime_error("recovery mismatch");
        for (Index i = 1; i <= count; ++i) {
            const auto item = reboot.value()->entryAt(i);
            if (item.status() != Status::Ok || item.value().payload != record(i).payload)
                throw std::runtime_error("payload mismatch");
        }
    }
    return 0;
} catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
}
