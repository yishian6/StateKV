cmake_minimum_required(VERSION 3.20)
project(StateKV LANGUAGES CXX)

include(CTest)

add_library(statekv_common STATIC src/common/crc32.cpp src/common/crc32c.cpp)
target_include_directories(statekv_common PUBLIC include)
target_compile_features(statekv_common PUBLIC cxx_std_17)

set(STATEKV_DEPS "${PROJECT_SOURCE_DIR}/third_party/install" CACHE PATH "Local dependency prefix")

# 拒绝 CMake 缓存或系统搜索路径意外选中另一套 ABI。
function(statekv_check_prefix)
    foreach(path IN LISTS ARGN)
        cmake_path(IS_PREFIX STATEKV_DEPS "${path}" NORMALIZE local_dependency)
        if(NOT local_dependency)
            message(FATAL_ERROR "Expected dependency under ${STATEKV_DEPS}, found ${path}. Check the prefix and clear stale CMake cache entries.")
        endif()
    endforeach()
endfunction()

option(STATEKV_BATCH_APPLY "Build NuRaft 3.0.0 with StateKV extensions" ON)
option(STATEKV_WRITE_TRACE "Enable optional single-proposal benchmark trace hooks" OFF)
if(STATEKV_WRITE_TRACE)
    add_compile_definitions(STATEKV_WRITE_TRACE)
endif()

option(STATEKV_BUILD_V4 "Build the V4 state machine and tests (requires local dependencies)" ON)
option(STATEKV_BUILD_BENCH "Build the closed-loop benchmark" OFF)
option(STATEKV_BUILD_M0 "Verify local NuRaft, brpc and RocksDB integration" OFF)
if(STATEKV_BUILD_V4 OR STATEKV_BUILD_M0)
    list(PREPEND CMAKE_PREFIX_PATH "${STATEKV_DEPS}")
    find_package(Protobuf 3.6.1 EXACT REQUIRED MODULE)
    statekv_check_prefix("${Protobuf_INCLUDE_DIR}" "${Protobuf_LIBRARY_RELEASE}"
                         "${Protobuf_PROTOC_EXECUTABLE}")
    # OpenSSL 使用系统库，不参与本地依赖前缀校验；最低 1.1.1。
    find_package(OpenSSL 1.1.1 REQUIRED)
    find_package(RocksDB 10.6.2 EXACT CONFIG REQUIRED PATHS "${STATEKV_DEPS}" NO_DEFAULT_PATH)
    statekv_check_prefix("${RocksDB_DIR}")
    find_package(Threads REQUIRED)

    # 主程序与依赖验收共用同一个 NuRaft 目标，避免头文件和静态库跨版本混用。
    set(nuraft_prefix "${STATEKV_DEPS}")
    if(STATEKV_BUILD_V4 AND STATEKV_BATCH_APPLY)
        include(patches/nuraft.cmake)
        statekv_prepare_nuraft(nuraft_prefix)
        # brpc 和 RocksDB 也导出原版 NuRaft 所在的公共头文件目录。
        include_directories(BEFORE SYSTEM "${nuraft_prefix}/include")
        add_compile_definitions(STATEKV_BATCH_APPLY)
    endif()
    set(NuRaft_DIR "${nuraft_prefix}/lib/cmake/NuRaft")
    find_package(NuRaft CONFIG REQUIRED PATHS "${nuraft_prefix}" NO_DEFAULT_PATH)
    statekv_check_prefix("${NuRaft_DIR}")
    find_package(PkgConfig REQUIRED)
    pkg_check_modules(BRPC REQUIRED brpc=1.18.0)
    statekv_check_prefix("${BRPC_LIBDIR}" "${BRPC_INCLUDEDIR}")
endif()

if(STATEKV_BUILD_V4)
    add_subdirectory(proto)
    add_library(statekv_kv STATIC src/kv/state_machine.cpp)
    target_link_libraries(statekv_kv PUBLIC statekv_common statekv_proto RocksDB::rocksdb PRIVATE OpenSSL::Crypto)
    add_library(statekv_service STATIC src/service/kv_service.cpp)
    target_link_libraries(statekv_service PUBLIC statekv_kv Threads::Threads)
    add_library(statekv_rpc STATIC src/rpc/brpc_service.cpp)
    target_link_libraries(statekv_rpc PUBLIC statekv_service statekv_proto)
    add_library(statekv_config STATIC src/config/cluster_config.cpp)
    target_link_libraries(statekv_config PUBLIC statekv_common statekv_proto)
    add_library(statekv_raft STATIC src/raft/group_proposal.cpp src/raft/proposal_queue.cpp src/raft/disk_log_store.cpp src/raft/snapshot_store.cpp src/raft/log_compaction.cpp src/raft/raft_node.cpp)
    target_link_libraries(statekv_raft PUBLIC statekv_service statekv_proto PRIVATE statekv_wal RocksDB::rocksdb NuRaft::static_lib)
    add_library(statekv_wal STATIC src/wal/segmented_wal.cpp)
    target_include_directories(statekv_wal PUBLIC ${PROJECT_SOURCE_DIR}/src)
    target_link_libraries(statekv_wal PUBLIC statekv_common Threads::Threads)

    # GroupCommitWriter 只用于独立 WAL 实验。服务端由 Raft 提案队列决定批次。
    if(BUILD_TESTING OR STATEKV_BUILD_BENCH)
        add_library(statekv_wal_test_support STATIC src/wal/group_commit.cpp)
        target_link_libraries(statekv_wal_test_support PUBLIC statekv_wal)
    endif()

    add_executable(statekv-server apps/server_main.cpp)
    target_include_directories(statekv-server SYSTEM PRIVATE ${BRPC_INCLUDE_DIRS})
    target_link_directories(statekv-server PRIVATE ${BRPC_STATIC_LIBRARY_DIRS})
    target_link_libraries(statekv-server PRIVATE
        statekv_rpc statekv_raft statekv_config statekv_service statekv_kv statekv_proto
        ${BRPC_STATIC_LIBRARIES} Threads::Threads)
    add_executable(statekv-cli apps/cli_main.cpp)
    target_include_directories(statekv-cli SYSTEM PRIVATE ${BRPC_INCLUDE_DIRS})
    target_link_directories(statekv-cli PRIVATE ${BRPC_STATIC_LIBRARY_DIRS})
    target_link_libraries(statekv-cli PRIVATE
        statekv_config statekv_proto ${BRPC_STATIC_LIBRARIES} Threads::Threads)

    if(BUILD_TESTING)
        find_package(GTest REQUIRED MODULE)
        statekv_check_prefix("${GTEST_INCLUDE_DIR}" "${GTEST_LIBRARY}" "${GTEST_MAIN_LIBRARY}")
        add_subdirectory(tests/unit)
        add_subdirectory(tests/storage)
        # brpc 未做 TSan 插桩，服务对象生命周期与线程交接会产生无法与真实缺陷区分的报告；
        # 自有线程模块（KVService/状态机）的 TSan 覆盖在 tests/unit，brpc 集成在 ASan 下验证。
        if(NOT CMAKE_CXX_FLAGS MATCHES "-fsanitize=thread")
            add_subdirectory(tests/integration)
            add_subdirectory(tests/cluster)
        endif()
    endif()
    if(STATEKV_BUILD_BENCH)
        add_subdirectory(tests/bench)
    endif()
endif()

if(STATEKV_BUILD_M0)
    if(NOT BUILD_TESTING)
        message(FATAL_ERROR "STATEKV_BUILD_M0 requires BUILD_TESTING")
    endif()
    find_package(Python3 3.8 REQUIRED COMPONENTS Interpreter)
    add_subdirectory(tests/m0)
endif()
