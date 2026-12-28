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

static uint64_t *counter;
static int (*sync_fd)(int);

__attribute__((constructor)) static void setup(void) {
    sync_fd = dlsym(RTLD_NEXT, "fdatasync");
    const char *path = getenv("SKV_SYNC_COUNT");
    if (!sync_fd || !path) _exit(97);
    int fd = open(path, O_RDWR | O_CLOEXEC);
    if (fd < 0) _exit(97);
    counter = mmap(NULL, sizeof(*counter), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    close(fd);
    if (counter == MAP_FAILED) _exit(97);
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
            if (strstr(path, "/raft_wal/wal-"))
                __atomic_fetch_add(counter, 1, __ATOMIC_RELAXED);
        }
    }
    errno = saved;
    return rc;
}
