#!/bin/bash
# 从仓库根目录执行，使用已核验的 M4 复测包提供依赖与基线。
set -euo pipefail
old=${1:-build/archives/m4/statekv-m46-recheck}
(cd "$old" && sha256sum --quiet -c SHA256SUMS)
base=statekv-m5-compare
baseline=${2:-}
if [[ -n "$baseline" ]]; then
  (cd "$baseline" && sha256sum --quiet -c SHA256SUMS)
  base=statekv-m5d-compare
fi
mkdir -p build/dist build/archives/m5
stage=$(mktemp -d build/archives/m5/assemble-XXXXXX)
out=$stage/$base
bin=$out/build/release
mkdir -p "$bin/tests/"{bench,cluster} "$out/tests/"{bench,cluster}
cp -r "$old/lib" "$old/licenses" "$old/server.patch" "$out/"
cp "$old/build/release/statekv-server" "$bin/statekv-server-m4"
cp build/release/statekv-{cli,server} "$bin/"
cp build/release/tests/bench/{kv_bench,statekv_bench_progress} "$bin/tests/bench/"
cp build/release/tests/cluster/statekv-compare-replicas "$bin/tests/cluster/"
for file in "$bin"/statekv-* "$bin"/tests/{bench,cluster}/*; do
  strip --strip-debug "$file"
  patchelf --remove-rpath "$file"
done
if [[ -n "$baseline" ]]; then
  cp "$baseline/build/release/statekv-server" "$bin/statekv-server-m5c"
fi
grep -E '^CMAKE_(BUILD_TYPE|CXX_FLAGS[^:]*):' build/release/CMakeCache.txt > "$bin/CMakeCache.txt"
cp tests/bench/{compare,run,provenance,report}.py "$out/tests/bench/"
cp tests/cluster/cluster_test.py "$out/tests/cluster/"
cp tests/bench/compare.sh "$out/run.sh"
cp tests/bench/wal_sync_counter.c "$out/"
gcc -O2 -Wall -Werror -shared -fPIC "$out/wal_sync_counter.c" -o "$out/lib/count.so" -ldl
printf 'M4: %s\nM5: %s\n' "$(cut -d, -f1 "$old/REVISION") (server only, common M5 client)" "$(git log -1 --format=%H -- src apps include)" > "$out/REVISION"
if [[ -n "$baseline" ]]; then
  echo "M5-C baseline: $(grep '^M5:' "$baseline/REVISION")" >> "$out/REVISION"
fi
if ! git diff --quiet HEAD -- src apps include tests/bench; then
  git diff HEAD -- src apps include tests/bench > "$out/working-tree.patch"
  echo "M5 includes working-tree.patch" >> "$out/REVISION"
fi
cp tests/bench/compare.md "$out/README.md"
(cd "$out" && find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum >SHA256SUMS)
bash "$out/run.sh" check 2
tar -C "$stage" -czf "$stage/$base.tar.gz" "$base"
mv "$stage/$base.tar.gz" build/dist/
(cd build/dist && sha256sum "$base.tar.gz" > "$base.tar.gz.sha256")
