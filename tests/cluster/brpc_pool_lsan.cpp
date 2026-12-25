#include <bthread/unstable.h>
#include <sanitizer/lsan_interface.h>

// brpc 1.18.0 server.cpp:931-937,1338-1347 deliberately retains the pool
// after Join. The non-instrumented archive lacks its scoped LSan annotation.
// Restrict the exemption to the initialized pool in the ASan test node.
extern "C" int __real_bthread_keytable_pool_init(bthread_keytable_pool_t* pool);
extern "C" int __wrap_bthread_keytable_pool_init(bthread_keytable_pool_t* pool) {
    const int rc = __real_bthread_keytable_pool_init(pool);
    if (rc == 0) __lsan_ignore_object(pool);
    return rc;
}
