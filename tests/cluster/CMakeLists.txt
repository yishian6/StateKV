find_package(Python3 3.8 REQUIRED COMPONENTS Interpreter)

add_test(NAME statekv_three_node_cluster
    COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/cluster_test.py
            $<TARGET_FILE:statekv-server> $<TARGET_FILE:statekv-cli>)
set_tests_properties(statekv_three_node_cluster PROPERTIES TIMEOUT 180)
