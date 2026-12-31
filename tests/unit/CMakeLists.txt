statekv_test(statekv_unit_tests 30 state_machine_test.cpp kv_service_test.cpp cluster_config_test.cpp
    storage_helpers_test.cpp)
target_link_libraries(statekv_unit_tests PRIVATE statekv_service statekv_kv
    statekv_config statekv_proto)

statekv_test(statekv_raft_tests 30 raft_options_test.cpp snapshot_store_test.cpp disk_log_store_test.cpp proposal_queue_test.cpp)
target_link_libraries(statekv_raft_tests PRIVATE statekv_raft NuRaft::static_lib)

# 仅在独立进程拦截 fdatasync，避免影响其他测试和 Sanitizer。
if(CMAKE_BUILD_TYPE MATCHES "^(Release|RelWithDebInfo)$")
    statekv_test(statekv_raft_sync_tests 20 disk_log_sync_test.cpp)
    target_link_libraries(statekv_raft_sync_tests PRIVATE statekv_raft NuRaft::static_lib)
    target_link_options(statekv_raft_sync_tests PRIVATE -Wl,--wrap=fdatasync)
endif()
