add_executable(statekv_wal_tests segmented_wal_test.cpp)
target_include_directories(statekv_wal_tests PRIVATE ${PROJECT_SOURCE_DIR}/tests)
target_link_libraries(statekv_wal_tests PRIVATE GTest::gtest_main statekv_wal_test_support)
add_test(NAME statekv_wal_tests COMMAND statekv_wal_tests)
set_tests_properties(statekv_wal_tests PROPERTIES TIMEOUT 30)

# 链接器包装只作用于独立测试进程，避免与 Sanitizer 的系统调用拦截器干扰。
if(CMAKE_BUILD_TYPE MATCHES "^(Release|RelWithDebInfo)$")
    add_executable(statekv_wal_fault_tests wal_fault_test.cpp)
    target_include_directories(statekv_wal_fault_tests PRIVATE ${PROJECT_SOURCE_DIR}/tests)
    target_link_libraries(statekv_wal_fault_tests PRIVATE GTest::gtest_main statekv_wal_test_support)
    target_link_options(statekv_wal_fault_tests PRIVATE
        -Wl,--wrap=pread,--wrap=pwrite,--wrap=write,--wrap=fsync,--wrap=fdatasync,--wrap=rename,--wrap=unlink)
    add_test(NAME statekv_wal_fault_tests COMMAND statekv_wal_fault_tests)
    set_tests_properties(statekv_wal_fault_tests PROPERTIES TIMEOUT 90)
endif()

if(CMAKE_BUILD_TYPE MATCHES "^(Release|RelWithDebInfo)$")
    find_package(Python3 3.8 REQUIRED COMPONENTS Interpreter)
    add_executable(statekv_snapshot_fault_node snapshot_fault_test.cpp)
    target_include_directories(statekv_snapshot_fault_node PRIVATE ${PROJECT_SOURCE_DIR}/src)
    target_link_libraries(statekv_snapshot_fault_node PRIVATE statekv_raft NuRaft::static_lib)
    target_link_options(statekv_snapshot_fault_node PRIVATE
        -Wl,--wrap=write,--wrap=fsync,--wrap=rename)
    add_test(NAME statekv_snapshot_faults
        COMMAND ${Python3_EXECUTABLE} -B ${CMAKE_CURRENT_SOURCE_DIR}/snapshot_fault_test.py
                $<TARGET_FILE:statekv_snapshot_fault_node>)
    set_tests_properties(statekv_snapshot_faults PROPERTIES TIMEOUT 120)
    add_executable(statekv_install_fault_node install_fault_test.cpp)
    target_include_directories(statekv_install_fault_node PRIVATE ${PROJECT_SOURCE_DIR}/src)
    target_link_libraries(statekv_install_fault_node PRIVATE statekv_raft statekv_wal NuRaft::static_lib)
    target_link_options(statekv_install_fault_node PRIVATE -Wl,--wrap=rename)
    add_test(NAME statekv_install_faults
        COMMAND ${Python3_EXECUTABLE} -B ${CMAKE_CURRENT_SOURCE_DIR}/install_fault_test.py
                $<TARGET_FILE:statekv_install_fault_node>)
    set_tests_properties(statekv_install_faults PROPERTIES TIMEOUT 120)
endif()
