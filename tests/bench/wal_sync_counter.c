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

// 与 compare.py 共用 52 个 uint64_t。前四项为累计同步、起止时间、窗口同步。
struct metrics {
    uint64_t total, start_us, end_us, syncs;
    uint64_t batches[32], applied[16];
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

void statekv_count_apply(size_t entries) {
    if (!counter || !entries || entries > 16) _exit(97);
    if (measuring()) __atomic_fetch_add(&counter->applied[entries - 1], 1, __ATOMIC_RELAXED);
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

// 单独的诊断轮次才分配事件缓冲。只有初始 Leader 收到采样窗口。
// 保留预热到排空的事件，离线按入队时间筛选，避免漏掉窗口末尾的慢请求。
struct trace_event {
    uint64_t ns, id, value;
    char kind;
    char ready;
    char padding[6];
};
enum { max_events = 6000000 };
static struct trace_event *events;
static uint64_t used;
static const char *trace_path;

__attribute__((constructor)) static void prepare_trace(void) {
    trace_path = getenv("SKV_WRITE_TRACE");
    if (!trace_path) return;
    events = calloc(max_events, sizeof(*events));
    if (!events) _exit(97);
}

void statekv_trace_event(char kind, uint64_t id, uint64_t value) {
    if (!events || !__atomic_load_n(&counter->start_us, __ATOMIC_ACQUIRE)) return;
    uint64_t slot = __atomic_fetch_add(&used, 1, __ATOMIC_RELAXED);
    if (slot >= max_events) return;
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts)) _exit(97);
    struct trace_event *event = events + slot;
    event->ns = (uint64_t)ts.tv_sec * 1000000000 + ts.tv_nsec;
    event->id = id;
    event->value = value;
    event->kind = kind;
    __atomic_store_n(&event->ready, 1, __ATOMIC_RELEASE);
}

__attribute__((destructor)) static void save_trace(void) {
    uint64_t count = __atomic_load_n(&used, __ATOMIC_ACQUIRE);
    if (!count) return;
    if (count > max_events) _exit(98);
    for (uint64_t i = 0; i < count; ++i)
        if (!__atomic_load_n(&events[i].ready, __ATOMIC_ACQUIRE)) _exit(98);
    FILE *out = fopen(trace_path, "wbx");
    if (!out || fwrite(events, sizeof(*events), count, out) != count || fclose(out)) _exit(98);
}
