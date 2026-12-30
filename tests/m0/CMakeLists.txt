set(STATEKV_DEPS "${PROJECT_SOURCE_DIR}/third_party/install" CACHE PATH "Local dependency prefix")
set(NURAFT_EXAMPLES "${PROJECT_SOURCE_DIR}/third_party/NuRaft-3.0.0/examples" CACHE PATH
    "Example sources from the NuRaft release used to build the installed library")
list(PREPEND CMAKE_PREFIX_PATH "${STATEKV_DEPS}")
find_package(OpenSSL REQUIRED)
find_package(NuRaft CONFIG REQUIRED PATHS "${STATEKV_DEPS}" NO_DEFAULT_PATH)
statekv_check_prefix("${NuRaft_DIR}")
find_package(PkgConfig REQUIRED)
pkg_check_modules(BRPC REQUIRED brpc=1.18.0)
statekv_check_prefix("${BRPC_LIBDIR}" "${BRPC_INCLUDEDIR}")
message(STATUS "M0 Protobuf ${Protobuf_VERSION}, brpc ${BRPC_VERSION}, NuRaft examples ${NURAFT_EXAMPLES}")

add_library(m0_protocol STATIC)
protobuf_generate(TARGET m0_protocol PROTOS probe.proto)
target_include_directories(m0_protocol PUBLIC "${CMAKE_CURRENT_BINARY_DIR}")
target_link_libraries(m0_protocol PUBLIC protobuf::libprotobuf)

get_target_property(nuraft_headers NuRaft::static_lib INTERFACE_INCLUDE_DIRECTORIES)
add_library(m0_example STATIC "${NURAFT_EXAMPLES}/in_memory_log_store.cxx")
target_compile_options(m0_example PRIVATE -Wno-pedantic) # Upstream __nocopy__ adds a semicolon.
target_include_directories(m0_example SYSTEM PUBLIC "${NURAFT_EXAMPLES}" "${NURAFT_EXAMPLES}/echo"
    "${nuraft_headers}/libnuraft")
target_link_libraries(m0_example PUBLIC NuRaft::static_lib Threads::Threads)

add_library(m0_raft STATIC raft_probe.cpp)
target_link_libraries(m0_raft PUBLIC m0_example)
add_executable(statekv_m0_raft raft_main.cpp)
target_link_libraries(statekv_m0_raft PRIVATE m0_raft)

add_executable(statekv_m0 main.cpp)
add_dependencies(statekv_m0 statekv_m0_raft)
target_compile_features(statekv_m0 PRIVATE cxx_std_17)
target_include_directories(statekv_m0 SYSTEM PRIVATE ${BRPC_INCLUDE_DIRS})
target_link_directories(statekv_m0 PRIVATE ${BRPC_STATIC_LIBRARY_DIRS})
set(m0_rpc_libs ${BRPC_STATIC_LIBRARIES})
if(CMAKE_CXX_FLAGS MATCHES "-fsanitize=thread")
    # Keep the uninstrumented bthread runtime separate from the instrumented
    # service, protobuf messages and callbacks in the executable.
    set(archive "${BRPC_LIBDIR}/libbrpc.a")
    set(runtime "${CMAKE_CURRENT_BINARY_DIR}/libm0_brpc.so")
    set(deps ${BRPC_STATIC_LDFLAGS})
    list(REMOVE_ITEM deps -lbrpc)
    add_custom_command(OUTPUT "${runtime}"
        COMMAND ${CMAKE_CXX_COMPILER} -shared -Wl,-z,defs,-Bsymbolic-functions,-soname,libm0_brpc.so
            -Wl,--whole-archive "${archive}" -Wl,--no-whole-archive ${deps} -pthread -o "${runtime}"
        DEPENDS "${archive}" VERBATIM)
    add_custom_target(m0_brpc_runtime DEPENDS "${runtime}")
    add_dependencies(statekv_m0 m0_brpc_runtime)
    list(REMOVE_ITEM m0_rpc_libs brpc)
    list(PREPEND m0_rpc_libs "${runtime}")
endif()
target_link_libraries(statekv_m0 PRIVATE m0_protocol m0_raft RocksDB::rocksdb
    ${m0_rpc_libs} Threads::Threads)
add_test(NAME statekv_m0 COMMAND ${Python3_EXECUTABLE}
    "${CMAKE_CURRENT_SOURCE_DIR}/run.py" $<TARGET_FILE:statekv_m0>)
set_tests_properties(statekv_m0 PROPERTIES TIMEOUT 45)
add_test(NAME statekv_m0_raft COMMAND ${Python3_EXECUTABLE}
    "${CMAKE_CURRENT_SOURCE_DIR}/run.py" $<TARGET_FILE:statekv_m0_raft> raft)
set_tests_properties(statekv_m0_raft PROPERTIES TIMEOUT 25)
if(TARGET m0_brpc_runtime)
    set_property(TEST statekv_m0 PROPERTY ENVIRONMENT
        "TSAN_OPTIONS=$ENV{TSAN_OPTIONS}:suppressions=${CMAKE_CURRENT_SOURCE_DIR}/brpc-tsan.supp")
endif()
