add_executable(statekv_unit_tests state_machine_test.cpp kv_service_test.cpp)
target_link_libraries(statekv_unit_tests PRIVATE GTest::gtest_main statekv_service statekv_kv
    statekv_proto)
target_include_directories(statekv_unit_tests PRIVATE ${PROJECT_SOURCE_DIR}/tests)
add_test(NAME statekv_unit_tests COMMAND statekv_unit_tests)
set_tests_properties(statekv_unit_tests PROPERTIES TIMEOUT 30)
