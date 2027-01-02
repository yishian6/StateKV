#!/usr/bin/env bash
# CI 只构建核心测试需要的依赖。NuRaft 继续由项目按补丁摘要构建。
set -euo pipefail
cd "$(dirname "$0")/.."
install_dependency() {
    local name=$1 source=$2
    shift 2
    cmake -G Ninja -S "$source" -B "build/deps/$name" \
        -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$PWD/third_party/install" \
        -DCMAKE_INSTALL_LIBDIR=lib "$@"
    cmake --build "build/deps/$name" --target install -j2
}

install_dependency gtest /usr/src/googletest -DBUILD_GMOCK=OFF
install_dependency protobuf third_party/protobuf/cmake -Dprotobuf_BUILD_TESTS=OFF \
    -Dprotobuf_WITH_ZLIB=OFF -DCMAKE_CXX_STANDARD=14
# UBSan 的虚表检查需要 Release 静态库提供 RocksDB 类型信息。
install_dependency rocksdb third_party/rocksdb -DROCKSDB_BUILD_SHARED=OFF -DUSE_RTTI=ON \
    -DWITH_TESTS=OFF -DWITH_GFLAGS=OFF -DWITH_BENCHMARK_TOOLS=OFF \
    -DWITH_CORE_TOOLS=OFF -DWITH_TOOLS=OFF -DWITH_TRACE_TOOLS=OFF -DWITH_LIBURING=OFF -DFAIL_ON_WARNINGS=OFF -DPORTABLE=ON
