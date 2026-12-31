add_executable(statekv_unit_tests state_machine_test.cpp kv_service_test.cpp cluster_config_test.cpp)
target_link_libraries(statekv_unit_tests PRIVATE GTest::gtest_main statekv_service statekv_kv
    statekv_config statekv_proto)
target_include_directories(statekv_unit_tests PRIVATE ${PROJECT_SOURCE_DIR}/tests)
add_test(NAME statekv_unit_tests COMMAND statekv_unit_tests)
set_tests_properties(statekv_unit_tests PROPERTIES TIMEOUT 30)

add_executable(statekv_raft_tests raft_options_test.cpp snapshot_store_test.cpp disk_log_store_test.cpp proposal_queue_test.cpp)
target_include_directories(statekv_raft_tests PRIVATE ${PROJECT_SOURCE_DIR}/tests ${PROJECT_SOURCE_DIR}/src)
target_link_libraries(statekv_raft_tests PRIVATE GTest::gtest_main statekv_raft NuRaft::static_lib)
add_test(NAME statekv_raft_tests COMMAND statekv_raft_tests)
set_tests_properties(statekv_raft_tests PROPERTIES TIMEOUT 30)

# 仅在独立进程拦截 fdatasync，避免影响其他测试和 Sanitizer。
if(CMAKE_BUILD_TYPE MATCHES "^(Release|RelWithDebInfo)$")
    add_executable(statekv_raft_sync_tests disk_log_sync_test.cpp)
    target_include_directories(statekv_raft_sync_tests PRIVATE ${PROJECT_SOURCE_DIR}/tests ${PROJECT_SOURCE_DIR}/src)
    target_link_libraries(statekv_raft_sync_tests PRIVATE GTest::gtest_main statekv_raft NuRaft::static_lib)
    target_link_options(statekv_raft_sync_tests PRIVATE -Wl,--wrap=fdatasync)
    add_test(NAME statekv_raft_sync_tests COMMAND statekv_raft_sync_tests)
    set_tests_properties(statekv_raft_sync_tests PROPERTIES TIMEOUT 20)
endif()
