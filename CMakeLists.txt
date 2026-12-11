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

if(BUILD_TESTING)
    find_package(GTest REQUIRED)
    add_subdirectory(tests/unit)
    add_subdirectory(tests/simulation)
endif()
