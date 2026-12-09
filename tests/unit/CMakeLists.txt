add_executable(statekv_unit_tests common_test.cpp proto_test.cpp kv_test.cpp raft_log_test.cpp)
target_link_libraries(statekv_unit_tests PRIVATE GTest::gtest_main statekv_kv statekv_raft)
add_test(NAME statekv_unit_tests COMMAND statekv_unit_tests)
