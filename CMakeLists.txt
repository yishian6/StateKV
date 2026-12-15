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

if(BUILD_TESTING)
    find_package(GTest REQUIRED)
    add_subdirectory(tests/unit)
    add_subdirectory(tests/simulation)
    add_subdirectory(tests/storage_fault)
endif()
