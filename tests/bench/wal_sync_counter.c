// Linux 诊断包专用。调用原始 fdatasync，仅对成功的 WAL 段同步计数。
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <unistd.h>
#include <sys/stat.h>
#include <time.h>

// 与 compare.py 共用 36 个 uint64_t。前四项为累计同步、起止时间、窗口同步。
struct metrics {
    uint64_t total, start_us, end_us, syncs;
    uint64_t batches[32];
};
static struct metrics *counter;
static int (*sync_fd)(int);

__attribute__((constructor)) static void setup(void) {
    sync_fd = dlsym(RTLD_NEXT, "fdatasync");
    const char *path = getenv("SKV_SYNC_COUNT");
    if (!sync_fd || !path) _exit(97);
    int fd = open(path, O_RDWR | O_CLOEXEC);
    if (fd < 0) _exit(97);
    struct stat st;
    if (fstat(fd, &st) || st.st_size != sizeof(*counter)) _exit(97);
    counter = mmap(NULL, sizeof(*counter), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (counter == MAP_FAILED) _exit(97);
}

static int measuring(void) {
    uint64_t start = __atomic_load_n(&counter->start_us, __ATOMIC_ACQUIRE);
    if (!start) return 0;
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts)) _exit(97);
    uint64_t now = (uint64_t)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
    return now >= start && now < counter->end_us;
}

void statekv_count_proposal(size_t entries) {
    if (!counter || !entries || entries > 32) _exit(97);
    if (measuring()) __atomic_fetch_add(&counter->batches[entries - 1], 1, __ATOMIC_RELAXED);
}

int fdatasync(int fd) {
    if (!sync_fd) _exit(97);
    int rc = sync_fd(fd);
    int saved = errno;
    if (!rc && counter) {
        char link[64], path[4096];
        snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
        ssize_t n = readlink(link, path, sizeof(path) - 1);
        if (n > 0) {
            path[n] = 0;
            if (strstr(path, "/raft_wal/wal-")) {
                __atomic_fetch_add(&counter->total, 1, __ATOMIC_RELAXED);
                if (measuring()) __atomic_fetch_add(&counter->syncs, 1, __ATOMIC_RELAXED);
            }
        }
    }
    errno = saved;
    return rc;
}
