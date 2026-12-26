add_library(statekv_proto STATIC)
protobuf_generate(TARGET statekv_proto PROTOS kv.proto command.proto config.proto snapshot.proto)
target_include_directories(statekv_proto PUBLIC "${CMAKE_CURRENT_BINARY_DIR}")
target_link_libraries(statekv_proto PUBLIC protobuf::libprotobuf)
