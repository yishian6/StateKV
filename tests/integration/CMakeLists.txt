find_package(PkgConfig REQUIRED)
pkg_check_modules(BRPC REQUIRED brpc=1.18.0)
statekv_check_prefix("${BRPC_LIBDIR}" "${BRPC_INCLUDEDIR}")

add_executable(statekv_brpc_tests brpc_service_test.cpp)
target_compile_features(statekv_brpc_tests PRIVATE cxx_std_17)
target_include_directories(statekv_brpc_tests PRIVATE ${PROJECT_SOURCE_DIR}/tests)
target_include_directories(statekv_brpc_tests SYSTEM PRIVATE ${BRPC_INCLUDE_DIRS})
target_link_directories(statekv_brpc_tests PRIVATE ${BRPC_STATIC_LIBRARY_DIRS})

# brpc 集成测试在 ASan/UBSan 与 Release 下构建；TSan 见顶层 CMake 的排除说明。
set(statekv_rpc_libs ${BRPC_STATIC_LIBRARIES})

target_link_libraries(statekv_brpc_tests PRIVATE
    statekv_rpc statekv_service statekv_kv statekv_proto GTest::gtest_main
    ${statekv_rpc_libs} Threads::Threads)
# brpc 全局 worker 线程在同一进程内持续存在，每个用例单独进程运行以隔离服务状态。
set(statekv_brpc_cases
    PutGetCasDeleteThroughRpc
    RejectsInvalidRequestsWithoutApplyingThem
    ResponseLossRetryReturnsOriginalRevision
    ConcurrentCasHasSingleWinner
    QueueCapacityZeroReturnsBusy
    StorageFailureClosesAdmission
    ShutdownDrainsInFlightRpc)
foreach(case IN LISTS statekv_brpc_cases)
    add_test(NAME statekv_brpc_${case}
        COMMAND statekv_brpc_tests --gtest_filter=BrpcServiceTest.${case})
    set_tests_properties(statekv_brpc_${case} PROPERTIES TIMEOUT 60)
endforeach()
