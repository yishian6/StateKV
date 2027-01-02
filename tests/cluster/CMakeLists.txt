find_package(Python3 3.8 REQUIRED COMPONENTS Interpreter)

function(statekv_cluster_case name)
    add_test(NAME statekv_three_node_${name}
        COMMAND ${Python3_EXECUTABLE} -B ${CMAKE_CURRENT_SOURCE_DIR}/cluster_test.py
                $<TARGET_FILE:statekv-server> $<TARGET_FILE:statekv-cli> ${ARGN})
    set_tests_properties(statekv_three_node_${name} PROPERTIES TIMEOUT 180)
endfunction()

if(STATEKV_BATCH_APPLY)
    statekv_cluster_case(baseline --baseline)
    statekv_cluster_case(cluster --expect-read-index)
else()
    statekv_cluster_case(cluster --expect-log-read)
endif()
statekv_cluster_case(group_commit --group-commit)

add_test(NAME statekv_state_binding
    COMMAND ${Python3_EXECUTABLE} -B ${CMAKE_CURRENT_SOURCE_DIR}/state_binding_test.py
            $<TARGET_FILE:statekv-server> $<TARGET_FILE:statekv-cli>)
set_tests_properties(statekv_state_binding PROPERTIES TIMEOUT 180)

# 单独链接小段节点，生产服务不包含注入入口。
add_executable(statekv-recovery-node
    ${PROJECT_SOURCE_DIR}/src/raft/group_proposal.cpp
    ${PROJECT_SOURCE_DIR}/src/raft/disk_log_store.cpp
    ${PROJECT_SOURCE_DIR}/apps/server_main.cpp
    ${PROJECT_SOURCE_DIR}/src/raft/raft_node.cpp)
target_compile_definitions(statekv-recovery-node PRIVATE STATEKV_RECOVERY_TEST)
target_include_directories(statekv-recovery-node PRIVATE ${CMAKE_CURRENT_SOURCE_DIR} ${PROJECT_SOURCE_DIR}/src)
target_include_directories(statekv-recovery-node SYSTEM PRIVATE ${BRPC_INCLUDE_DIRS})
target_link_directories(statekv-recovery-node PRIVATE ${BRPC_STATIC_LIBRARY_DIRS})
target_link_libraries(statekv-recovery-node PRIVATE
    statekv_rpc statekv_raft statekv_config statekv_service statekv_kv statekv_proto
    statekv_wal RocksDB::rocksdb NuRaft::static_lib ${BRPC_STATIC_LIBRARIES} Threads::Threads)

function(recovery_case name timeout scenario)
    add_test(NAME statekv_${name}
        COMMAND ${Python3_EXECUTABLE} -B ${CMAKE_CURRENT_SOURCE_DIR}/recovery_test.py
            $<TARGET_FILE:statekv-recovery-node> $<TARGET_FILE:statekv-cli> ${scenario} ${ARGN})
    set_tests_properties(statekv_${name} PROPERTIES TIMEOUT ${timeout})
endfunction()

foreach(scenario batch group_mixed group_drain group_config followers conflict
                 snapshot snapshot_short snapshot_worker snapshot_async_install)
    recovery_case(recovery_${scenario} 100 ${scenario})
endforeach()
if(CMAKE_BUILD_TYPE MATCHES "^(Release|RelWithDebInfo)$")
    target_sources(statekv-recovery-node PRIVATE node_fault.cpp)
    target_link_options(statekv-recovery-node PRIVATE
        -Wl,--wrap=pwrite,--wrap=fsync,--wrap=fdatasync,--wrap=rename)
    foreach(scenario single_slow batch_slow group_slow group_small group_cross group_error group_crash group_split_error
                     batch_sync batch_crash batch_tail batch_quorum snapshot_crash snapshot_before snapshot_after snapshot_error enospc eio sync manifest crash meta state)
        recovery_case(recovery_${scenario} 100 ${scenario})
    endforeach()
    foreach(scenario snapshot_before snapshot_after snapshot_error)
        recovery_case(async_${scenario} 100 ${scenario} --async-snapshot)
    endforeach()
endif()

add_test(NAME statekv_snapshot_restart
    COMMAND ${Python3_EXECUTABLE} -B ${CMAKE_CURRENT_SOURCE_DIR}/snapshot_test.py
            $<TARGET_FILE:statekv-server> $<TARGET_FILE:statekv-cli>)
set_tests_properties(statekv_snapshot_restart PROPERTIES TIMEOUT 180)

add_executable(statekv-compare-replicas compare_replicas.cpp)
target_link_libraries(statekv-compare-replicas PRIVATE statekv_proto RocksDB::rocksdb)
add_test(NAME statekv_history_model COMMAND ${Python3_EXECUTABLE} -B
    ${PROJECT_SOURCE_DIR}/tests/history/model_test.py)
recovery_case(restart_history 150 snapshot_restart_history $<TARGET_FILE:statekv-compare-replicas>)

if(CMAKE_CXX_FLAGS MATCHES "-fsanitize=address")
    target_sources(statekv-recovery-node PRIVATE brpc_pool_lsan.cpp)
    target_link_options(statekv-recovery-node PRIVATE -Wl,--wrap=bthread_keytable_pool_init)
endif()

if(STATEKV_BATCH_APPLY)
    foreach(scenario follower_catchup read_index read_index_rpc)
        recovery_case(recovery_${scenario} 100 ${scenario})
    endforeach()
    set(apply_scenarios batch group_config group_follower batch_apply_snapshot snapshot_restart_history)
    if(CMAKE_BUILD_TYPE MATCHES "^(Release|RelWithDebInfo)$")
        list(APPEND apply_scenarios batch_apply_crash batch_apply_error group_follower_quorum)
    endif()
    foreach(limit 8 16)
        foreach(scenario IN LISTS apply_scenarios)
            recovery_case(apply_${limit}_${scenario} 150 ${scenario}
                $<TARGET_FILE:statekv-compare-replicas> --apply-batch ${limit})
        endforeach()
    endforeach()
    recovery_case(apply_8_read_index_rpc 120 read_index_rpc --apply-batch 8)
endif()
