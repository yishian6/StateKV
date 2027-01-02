#!/bin/bash
# Build an isolated NuRaft extension without modifying the normal installation.
set -euo pipefail
cd "$(dirname "$0")/.."
echo '5c73ed83e6b43fc02ba66add1dabd2c23a2369a7340b6839208d6436bd2807db  third_party/NuRaft-3.0.0/src/handle_commit.cxx' | sha256sum -c -
echo 'ac10b9648f10114aa675843c39f0ac25be1f7c2857f3462a0523c68840f0a712  third_party/NuRaft-3.0.0/src/handle_append_entries.cxx' | sha256sum -c -
echo 'd0ab57249ad632cde02e5a727ba6fef4cedee3b0a0869b5f61bd32d11fd24141  third_party/NuRaft-3.0.0/include/libnuraft/raft_server.hxx' | sha256sum -c -
prefix=${1:-"$PWD/third_party/install/nuraft-apply"}
cmake_bin=${2:-cmake}
mkdir -p build
work=$(mktemp -d "$PWD/build/nuraft-apply.XXXXXXXX")
trap 'rm -rf -- "$work"' EXIT
src="$work/source"
cp -r third_party/NuRaft-3.0.0 "$src"
patch --fuzz=0 -d "$src" -p1 < patches/nuraft-3.0.0-apply.patch
patch --fuzz=0 -d "$src" -p1 < patches/nuraft-3.0.0-follower.patch
patch --fuzz=0 -d "$src" -p1 < patches/nuraft-3.0.0-read-index.patch
cp patches/commit_batch.hxx patches/follower_batch.hxx "$src/include/libnuraft/"
"$cmake_bin" -G Ninja -S "$src" -B "$work/obj" -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_CXX_STANDARD=17 -DCMAKE_INSTALL_PREFIX="$prefix" \
    -DBUILD_TESTING=OFF -DBUILD_EXAMPLES=OFF -DBOOST_INCLUDE_PATH=/usr/include \
    -DBOOST_LIBRARY_PATH="/usr/lib/$(gcc -dumpmachine)"
"$cmake_bin" --build "$work/obj" --target install -j2
