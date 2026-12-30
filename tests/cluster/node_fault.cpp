// Linux 测试专用。仅命中指定节点已打开的目标文件，原子更名留下命中证据。
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <unistd.h>
#include "batch_probe.h"

namespace {
bool hit(int fd, const char* name, const char* component, bool rocks_log = false,
         const char* suffix = "", const char* target = ".hit") {
    const int saved = errno;
    const char* mode = std::getenv("SKV_FAULT");
    const char* trigger = std::getenv("SKV_TRIGGER");
    if (!mode || !trigger || std::strcmp(mode, name) != 0) return false;
    char link[64], path[4096], source[4096], marker[4096];
    std::snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
    const auto n = ::readlink(link, path, sizeof(path) - 1);
    if (n > 0) {
        path[n] = 0;
        const int src = std::snprintf(source, sizeof(source), "%s%s", trigger, suffix);
        const int len = std::snprintf(marker, sizeof(marker), "%s%s", trigger, target);
        if (std::strstr(path, component) &&
            (!rocks_log || (n >= 4 && std::strcmp(path + n - 4, ".log") == 0)) &&
            src > 0 && src < static_cast<int>(sizeof(source)) &&
            len > 0 && len < static_cast<int>(sizeof(marker)) &&
            ::rename(source, marker) == 0) return true;
    }
    errno = saved;
    return false;
}

bool syncError(int fd) {
    return hit(fd, "meta", "/raft_meta/", true) || hit(fd, "state", "/state_db/", true);
}
}

extern "C" {
ssize_t __real_pwrite(int, const void*, size_t, off_t);
int __real_fsync(int);
int __real_rename(const char*, const char*);

int __wrap_rename(const char* from, const char* to) {
    // 仅命中新快照发布后、同一提交线程发起的 WAL 清单替换。
    static thread_local bool armed = false;
    const char* mode = std::getenv("SKV_FAULT");
    const char* trigger = std::getenv("SKV_TRIGGER");
    if (mode && trigger && std::strstr(to, "/snapshots/MANIFEST") &&
        (::access(trigger, F_OK) == 0)) armed = true;
    if (armed && mode && std::strstr(to, "/raft_wal/MANIFEST")) {
        if (std::strcmp(mode, "snapshot_before") == 0) std::_Exit(87);
        if (std::strcmp(mode, "snapshot_after") == 0) {
            if (__real_rename(from, to)) std::_Exit(99);
            std::_Exit(88);
        }
    }
    return __real_rename(from, to);
}
int __real_fdatasync(int);

ssize_t __wrap_pwrite(int fd, const void* data, size_t size, off_t offset) {
    if (offset > 0 && hit(fd, "enospc", "/raft_wal/wal-")) {
        errno = ENOSPC;
        return -1;
    }
    if (offset > 0 && hit(fd, "eio", "/raft_wal/wal-")) {
        errno = EIO;
        return -1;
    }
    return __real_pwrite(fd, data, size, offset);
}

int __wrap_fsync(int fd) {
    if (hit(fd, "snapshot_error", "/snapshots/manifest-") ||
        hit(fd, "manifest", "/raft_wal/MANIFEST.tmp") || syncError(fd)) {
        errno = EIO;
        return -1;
    }
    const int result = __real_fsync(fd);
    // WAL 已切换，快照正式清单尚未 rename。此时必须依靠安装意图前滚。
    if (result == 0 && hit(fd, "snapshot_crash", "/snapshots/manifest-")) std::_Exit(86);
    return result;
}

int __wrap_fdatasync(int fd) {
    // 只计数提案线程在本次共享批内实际发出的同步。故障标记由控制进程指定节点。
    if (statekv::activeGroup) ++statekv::activeGroup->syncs;
    const char* batch = std::getenv("SKV_BATCH_FAULT");
    if (batch && std::strcmp(batch, "batch_apply_error") == 0 &&
        hit(fd, "batch", "/state_db/", true, ".hit", ".eio")) {
        errno = EIO;
        return -1;
    }
    const bool armed = batch && *batch;
    const bool tail = armed && std::strcmp(batch, "batch_tail") == 0;
    const bool single = armed && std::strcmp(batch, "single_slow") == 0;
    const bool first = armed && (single || std::strcmp(batch, "group_follower_quorum") == 0 ||
                                  std::strcmp(batch, "group_small") == 0 ||
                                 std::strcmp(batch, "group_error") == 0 ||
                                 std::strcmp(batch, "group_crash") == 0);
    const char* phase = first ? ".arm" : (tail ? ".arm.third" : ".arm.first");
    const bool inject = armed && hit(fd, single ? "single_slow" : "batch",
                                     "/raft_wal/wal-", false, phase, ".arm.hit");
    if (inject && (tail || std::strcmp(batch, "batch_sync") == 0 ||
                   std::strcmp(batch, "group_error") == 0 ||
                   std::strcmp(batch, "group_split_error") == 0)) {
        errno = EIO;
        return -1;
    }
    if (inject && (single || std::strcmp(batch, "batch_slow") == 0 ||
                   std::strcmp(batch, "batch_quorum") == 0 ||
                   std::strcmp(batch, "group_follower_quorum") == 0 ||
                   std::strcmp(batch, "group_small") == 0 ||
                   std::strcmp(batch, "group_slow") == 0 ||
                   std::strcmp(batch, "group_cross") == 0)) {
        char release[4096];
        const int n = std::snprintf(release, sizeof(release), "%s.release", std::getenv("SKV_TRIGGER"));
        if (n < 0 || n >= static_cast<int>(sizeof(release))) std::_Exit(98);
        for (int i = 0; ::access(release, F_OK) != 0; ++i) {
            if (i >= 5000) std::_Exit(98);
            ::usleep(1000);
        }
    }
    if (hit(fd, "sync", "/raft_wal/wal-") || syncError(fd)) {
        errno = EIO;
        return -1;
    }
    const int result = __real_fdatasync(fd);
    if (result == 0 && armed) {
        if (inject && (std::strcmp(batch, "batch_crash") == 0 ||
                       std::strcmp(batch, "group_crash") == 0)) std::_Exit(86);
        if (tail) {
            hit(fd, "batch", "/raft_wal/wal-", false, ".arm.second", ".arm.third");
            hit(fd, "batch", "/raft_wal/wal-", false, ".arm.first", ".arm.second");
        }
        hit(fd, "batch", "/raft_wal/wal-", false, ".arm", ".arm.first");
    }
    if (result == 0 && hit(fd, "crash", "/raft_wal/wal-")) std::_Exit(86);
    return result;
}
}
