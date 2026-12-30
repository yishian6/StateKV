// 每个子进程单独打开 RocksDB。只在发布线程拦截本地清单与候选目录的系统调用。
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <unistd.h>
#include "raft/snapshot_stream.h"

namespace {
thread_local int remaining = 0;
thread_local bool crash = false;
thread_local bool restore_previous = false;
thread_local bool renamed = false;
thread_local bool injected = false;
thread_local std::string root;

bool target(int fd) {
    if (!remaining) return false;
    char link[64], path[4096];
    std::snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
    const auto n = ::readlink(link, path, sizeof(path));
    if (n < 0 || n == static_cast<ssize_t>(sizeof(path))) std::_Exit(99);
    const std::string name(path, n);
    // RocksDB 内部 .tmp 写入由库管理，只截获已生成的候选副本与发布操作。
    return name == root || name == root + "/snapshots" ||
           (name.find(root + "/snapshots/") == 0 && name.find("/db.tmp") == std::string::npos);
}

template<class F>
auto intercept(bool selected, bool rename, F op) -> decltype(op()) {
    const bool cut = selected && --remaining == 0;
    if (cut && !crash) {
        injected = true;
        errno = EIO;
        return -1;
    }
    const auto result = op();
    if (selected && rename && result == 0) renamed = true;
    if (cut) std::_Exit(result < 0 ? 99 : (renamed ? 41 : 40));
    return result;
}
}

extern "C" {
int __real_fsync(int);
int __real_rename(const char*, const char*);
ssize_t __real_write(int, const void*, size_t);
int __wrap_fsync(int fd) {
    return intercept(target(fd), false, [&] { return __real_fsync(fd); });
}
int __wrap_rename(const char* from, const char* to) {
    if (restore_previous && root + "/snapshots/MANIFEST" == to) {
        // 模拟发布后读到另一份 CRC 合法的旧清单，发送器必须拒绝错代。
        if (__real_rename(from, to) || __real_rename((root + "/previous").c_str(), to))
            std::_Exit(99);
        restore_previous = false;
        return 0;
    }
    return intercept(remaining && root + "/snapshots/MANIFEST" == to, true,
                     [&] { return __real_rename(from, to); });
}
ssize_t __wrap_write(int fd, const void* p, size_t size) {
    return intercept(target(fd), false, [&] { return __real_write(fd, p, size); });
}
}

int main(int argc, char** argv) {
    using namespace statekv;
    if (argc != 5) return 2;
    root = argv[1];
    KVStateMachine::Options opts;
    opts.db_path = root + "/state_db";
    opts.cluster_id = "test";
    opts.node_id = 1;
    const std::string mode = argv[2];
    opts.require_existing = mode != "init";
    auto opened = KVStateMachine::open(opts);
    if (opened.status() != Status::Ok) return 3;
    auto& machine = *opened.value();
    SnapshotStore store(root, opts.cluster_id, opts.node_id, machine);
    const Index index = std::strtoul(argv[3], nullptr, 10);
    if (mode == "check") {
        auto latest = store.loadLatest();
        if (!index) return latest.status() == Status::NotFound ? 0 : 4;
        return latest.status() == Status::Ok && latest.value().index == index ? 0 : 5;
    }
    if (machine.advanceAppliedIndex(index, 1, "config") != Status::Ok) return 6;
    if (mode == "stale") {
        restore_previous = true;
        SnapshotTimings timings;
        auto result = SnapshotStream::publishSender(
            store, {index, 1, index, "config", machine.appliedPrefix()}, timings);
        return !restore_previous && result.status() == Status::Corruption ? 0 : 9;
    }
    crash = mode == "crash";
    remaining = std::atoi(argv[4]);
    const auto result = store.publish({index, 1, index, "config", machine.appliedPrefix()});
    remaining = 0;
    if (injected) return result == Status::Unavailable ? (renamed ? 41 : 40) : 7;
    return result == Status::Ok ? 0 : 8;
}
