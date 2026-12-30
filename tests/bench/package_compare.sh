#!/bin/bash
set -euo pipefail
deps=${1:-build/archives/m4/statekv-m46-recheck}
mode=${2:-quick}
(( $# <= 2 )) || { echo "用法：$0 [依赖包目录] [quick|profile|apply]" >&2; exit 2; }
case "$mode" in
  quick) build=build/release;;
  profile) build=build/write-trace; flag=STATEKV_WRITE_TRACE;;
  apply) build=build/apply; flag=STATEKV_BATCH_APPLY;;
  *) echo "未知打包模式 $mode" >&2; exit 2;;
esac
if [[ $mode != quick ]]; then
  grep -Fxq "$flag:BOOL=ON" "$build/CMakeCache.txt"
fi
(cd "$deps" && sha256sum --quiet -c SHA256SUMS)
base=statekv-$mode
mkdir -p build/dist build/archives
stage=$(mktemp -d build/archives/assemble-XXXXXX)
out=$stage/$base
bin=$out/build/release
mkdir -p "$bin/tests/"{bench,cluster} "$out/tests/"{bench,cluster}
cp -r "$deps/lib" "$deps/licenses" "$out/"
cp "$build"/statekv-{cli,server} "$bin/"
cp "$build"/tests/bench/{kv_bench,statekv_bench_progress} "$bin/tests/bench/"
cp "$build"/tests/cluster/statekv-compare-replicas "$bin/tests/cluster/"
for file in "$bin"/statekv-* "$bin"/tests/{bench,cluster}/*; do
  strip --strip-debug "$file"
  patchelf --remove-rpath "$file"
done
grep -E '^CMAKE_(BUILD_TYPE|CXX_FLAGS[^:]*):' "$build/CMakeCache.txt" > "$bin/CMakeCache.txt"
cp tests/bench/{compare,run,provenance,report,write_trace}.py "$out/tests/bench/"
cp tests/cluster/cluster_test.py "$out/tests/cluster/"
cp tests/bench/compare.sh "$out/run.sh"
cp tests/bench/wal_sync_counter.c "$out/"
gcc -O2 -Wall -Werror -shared -fPIC "$out/wal_sync_counter.c" -o "$out/lib/count.so" -ldl
git rev-parse HEAD > "$out/REVISION"
sources=(CMakeLists.txt src apps include patches tests/bench tests/cluster tests/m0 tests/unit)
if [[ -n $(git ls-files --others --exclude-standard -- "${sources[@]}") ]]; then
  echo "源码目录含未跟踪文件，working-tree.patch 不包含这些文件" | tee -a "$out/REVISION" >&2
fi
if ! git diff --quiet HEAD -- "${sources[@]}"; then
  git diff HEAD -- "${sources[@]}" > "$out/working-tree.patch"
  echo "Includes working-tree.patch" >> "$out/REVISION"
fi
if [[ $mode != quick ]]; then
  echo "$flag=ON" >> "$out/REVISION"
  cp src/common/write_trace.h "$out/"
fi
if [[ $mode == apply ]]; then
  cp -r patches "$out/"
fi
cp tests/bench/compare.md "$out/README.md"
(cd "$out" && find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum >SHA256SUMS)
bash "$out/run.sh" check 2
tar -C "$stage" -czf "$stage/$base.tar.gz" "$base"
mv "$stage/$base.tar.gz" build/dist/
(cd build/dist && sha256sum "$base.tar.gz" > "$base.tar.gz.sha256")
