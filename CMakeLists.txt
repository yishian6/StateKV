cmake_minimum_required(VERSION 3.20)
project(StateKV LANGUAGES CXX)

include(CTest)

find_package(Protobuf REQUIRED)
find_package(spdlog REQUIRED)
add_subdirectory(proto)

add_library(statekv_common src/common/crc32.cpp)
target_include_directories(statekv_common PUBLIC include)

add_library(statekv_kv src/kv/kv_state_machine.cpp)
target_link_libraries(statekv_kv PUBLIC statekv_common statekv_proto)

add_library(statekv_raft STATIC src/raft/raft_log.cpp src/raft/raft_core.cpp)
target_link_libraries(statekv_raft PUBLIC statekv_common statekv_proto)

add_library(statekv_storage STATIC
    src/storage/io.cpp
    src/storage/manifest.cpp
    src/storage/snapshot_store.cpp
    src/storage/snapshot_receiver.cpp
    src/storage/wal_codec.cpp
    src/storage/wal_storage.cpp)
target_link_libraries(statekv_storage PUBLIC statekv_common statekv_proto)

add_executable(statekv-wal-dump tools/wal_dump.cpp)
target_link_libraries(statekv-wal-dump PRIVATE statekv_storage)

find_package(Boost REQUIRED)
find_package(Threads REQUIRED)
add_library(statekv_net STATIC src/net/codec.cpp src/net/frame_reader.cpp src/net/rpc.cpp)
target_link_libraries(statekv_net PUBLIC statekv_common statekv_proto Boost::boost Threads::Threads)

add_library(statekv_server STATIC src/server/node.cpp src/server/kv_service.cpp)
target_link_libraries(statekv_server PUBLIC statekv_net statekv_raft statekv_storage statekv_kv)

add_library(statekv_config STATIC apps/config.cpp)
protobuf_generate(TARGET statekv_config PROTOS apps/cluster.proto)
target_include_directories(statekv_config PRIVATE "${CMAKE_CURRENT_BINARY_DIR}")
target_link_libraries(statekv_config PUBLIC statekv_common Boost::boost protobuf::libprotobuf)
add_executable(statekv-server apps/server_main.cpp)
target_link_libraries(statekv-server PRIVATE statekv_config statekv_server)
add_executable(statekv-cli apps/cli_main.cpp)
target_link_libraries(statekv-cli PRIVATE statekv_config statekv_net)

if(BUILD_TESTING)
    find_package(GTest REQUIRED)
    find_package(Python3 3.8 REQUIRED COMPONENTS Interpreter)
    add_test(NAME statekv_process_cluster COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/integration/process_cluster.py
        $<TARGET_FILE:statekv-server> $<TARGET_FILE:statekv-cli>)
    set_tests_properties(statekv_process_cluster PROPERTIES TIMEOUT 80)
    add_subdirectory(tests/unit)
    add_subdirectory(tests/simulation)
    add_subdirectory(tests/storage_fault)
    add_executable(statekv_server_tests tests/integration/node_test.cpp)
    target_link_libraries(statekv_server_tests PRIVATE GTest::gtest_main statekv_server)
    add_test(NAME statekv_server_tests COMMAND statekv_server_tests)
    set_tests_properties(statekv_server_tests PROPERTIES TIMEOUT 60)
    add_executable(statekv_net_tests tests/unit/codec_test.cpp tests/integration/frame_reader_test.cpp
        tests/integration/rpc_test.cpp)
    target_link_libraries(statekv_net_tests PRIVATE GTest::gtest_main statekv_net)
    add_test(NAME statekv_net_tests COMMAND statekv_net_tests)
    set_tests_properties(statekv_net_tests PROPERTIES TIMEOUT 20)
endif()

option(STATEKV_BUILD_M0 "Verify local NuRaft, brpc and RocksDB integration" OFF)
if(STATEKV_BUILD_M0)
    if(NOT BUILD_TESTING)
        message(FATAL_ERROR "STATEKV_BUILD_M0 requires BUILD_TESTING")
    endif()
    add_subdirectory(tests/m0)
endif()
