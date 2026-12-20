add_executable(statekv_wal_tests segmented_wal_test.cpp)
target_include_directories(statekv_wal_tests PRIVATE ${PROJECT_SOURCE_DIR}/tests)
target_link_libraries(statekv_wal_tests PRIVATE GTest::gtest_main statekv_wal statekv_common)
add_test(NAME statekv_wal_tests COMMAND statekv_wal_tests)
set_tests_properties(statekv_wal_tests PROPERTIES TIMEOUT 30)

# 链接器包装只作用于独立测试进程，避免与 Sanitizer 的系统调用拦截器干扰。
if(CMAKE_BUILD_TYPE MATCHES "^(Release|RelWithDebInfo)$")
    add_executable(statekv_wal_fault_tests wal_fault_test.cpp)
    target_include_directories(statekv_wal_fault_tests PRIVATE ${PROJECT_SOURCE_DIR}/tests)
    target_link_libraries(statekv_wal_fault_tests PRIVATE GTest::gtest_main statekv_wal)
    target_link_options(statekv_wal_fault_tests PRIVATE
        -Wl,--wrap=pwrite,--wrap=write,--wrap=fsync,--wrap=fdatasync,--wrap=rename,--wrap=unlink)
    add_test(NAME statekv_wal_fault_tests COMMAND statekv_wal_fault_tests)
    set_tests_properties(statekv_wal_fault_tests PROPERTIES TIMEOUT 90)
endif()
