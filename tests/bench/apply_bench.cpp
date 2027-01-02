// 独立状态机同步写基准。只接受新目录，输入预先生成，重启校验不计入采样。
#include "statekv/kv/state_machine.h"
#include "command.pb.h"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <iterator>
#include <stdexcept>
#include <vector>
#include <string_view>

namespace {
using Machine = statekv::KVStateMachine;
using Clock = std::chrono::steady_clock;
using statekv::Status;
struct Workload { size_t warm, count; };
thread_local uint64_t syncs = 0;
thread_local uint64_t sync_ns = 0;

void check(bool ok) {
    if (!ok) throw std::runtime_error("apply benchmark validation failed");
}

std::unique_ptr<Machine> openDb(const std::string& path, bool existing) {
    Machine::Options options;
    options.db_path = path;
    options.require_existing = existing;
    auto db = Machine::open(options);
    check(db.status() == Status::Ok);
    return std::move(db).value();
}

std::string command(size_t i) {
    statekv::v4::Command cmd;
    cmd.set_format_version(1);
    cmd.set_op(statekv::v4::Command::OP_PUT);
    cmd.set_client_id("client-" + std::to_string(i % 32));
    cmd.set_request_id(i / 32 + 1);
    cmd.set_key(std::to_string(1000000000000000ULL + i % 4096));
    cmd.set_value(std::string(248, 'v') + std::to_string(10000000 + i));
    return cmd.SerializeAsString();
}

void run(const std::string& path, size_t width, const Machine::Prefix& expected, Workload workload) {
    const auto [warm, count] = workload;
    auto db = openDb(path, false);
    std::vector<std::vector<Machine::Committed>> batches;
    for (size_t i = 0; i < warm + count; ++i) {
        if (i % width == 0) batches.emplace_back();
        batches.back().push_back({i + 1, 1, command(i)});
    }
    std::vector<double> latency;
    latency.reserve(count / width);
    Clock::time_point start;
    for (const auto& batch : batches) {
        const auto index = batch.front().index;
        if (index == warm + 1) {
            syncs = sync_ns = 0;
            start = Clock::now();
        }
        const auto before = Clock::now();
        if (width == 1) {
            auto r = db->apply(index, batch.front().bytes, 1);
            check(r.status() == Status::Ok && r.value().status == Status::Ok &&
                  r.value().revision == index);
        } else {
            auto r = db->applyBatch(batch);
            check(r.status() == Status::Ok && r.value().size() == width);
            for (size_t j = 0; j < width; ++j) {
                check(r.value()[j].status == Status::Ok && r.value()[j].revision == index + j);
            }
        }
        if (index > warm) {
            latency.push_back(std::chrono::duration<double, std::micro>(Clock::now() - before).count());
        }
    }
    const auto elapsed = std::chrono::duration<double>(Clock::now() - start).count();
    const auto calls = syncs;
    const auto ns = sync_ns;
    check(calls >= count / width);
    check(db->appliedPrefix() == expected);
    db.reset();
    db = openDb(path, true);
    check(db->appliedIndex() == warm + count && db->appliedPrefix() == expected);
    auto retry = db->apply(warm + count + 1, batches.back().back().bytes, 1);
    check(retry.status() == Status::Ok && retry.value().status == Status::Ok &&
          retry.value().revision == warm + count);
    std::sort(latency.begin(), latency.end());
    std::cout << width << ',' << count / elapsed << ',' << elapsed * 1e6 / count << ','
              << latency[(latency.size() * 99 - 1) / 100] << ',' << calls << ','
              << ns / 1000.0 / count << std::endl;
}
}  // namespace

extern "C" int __real_fdatasync(int);
extern "C" int __wrap_fdatasync(int fd) {
    const auto start = Clock::now();
    const int result = __real_fdatasync(fd);
    sync_ns += std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - start).count();
    ++syncs;
    return result;
}

int main(int argc, char** argv) {
    const bool quick = argc == 3 && std::string_view(argv[2]) == "--quick";
    if ((!quick && argc != 2) || !std::filesystem::create_directory(argv[1])) return 2;
    const Workload workload = quick ? Workload{256, 1024} : Workload{1024, 16384};
    const auto [warm, count] = workload;
    Machine::Prefix prefix{};
    for (size_t i = 0; i < warm + count; ++i) {
        check(Machine::extendPrefix(prefix, i + 1, 1, false, command(i)));
    }
    std::cout << "width,qps,us_per_op,batch_p99_us,fdatasync_count,sync_us_per_op" << std::endl;
    constexpr int widths[] = {1, 4, 8, 16};
    for (size_t offset : {0, 1, 2}) {
        for (size_t i = 0; i < std::size(widths); ++i) {
            const auto width = widths[(offset + i) % std::size(widths)];
            run(std::string(argv[1]) + "/" + std::to_string(offset) + "-" +
                std::to_string(width), width, prefix, workload);
        }
    }
}
