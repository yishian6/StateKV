#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
export PATH=/usr/bin:/bin
unset LD_PRELOAD PYTHONPATH PYTHONHOME
export LD_LIBRARY_PATH="$PWD/lib"
sha256sum --quiet -c SHA256SUMS
for cmd in python3 lscpu lsblk findmnt taskset nice; do command -v "$cmd" >/dev/null; done
for b in build/release/statekv-* build/release/tests/{bench/*,cluster/*} lib/count.so; do
  deps=$(ldd "$b")
  if grep -q 'not found' <<<"$deps"; then echo "$deps"; exit 1; fi
done
mode=${1:-check}
case "$mode" in
  check|quick|put32|profile|apply) count=${2-8};;
  smoke|profile-smoke|apply-smoke) count=${2-2};;
  *) echo "bash run.sh check|smoke|quick|put32|profile|profile-smoke|apply|apply-smoke [CPU数量]"; exit 2;;
esac
(( $# <= 2 )) || exit 2
[[ $count =~ ^[1-9][0-9]{0,5}$ ]] || { echo "CPU 数量必须为正整数" >&2; exit 2; }
case "$mode" in
  apply*) required=STATEKV_BATCH_APPLY=ON;;
  profile*) required=STATEKV_WRITE_TRACE=ON;;
  *) required=;;
esac
if [[ -n "$required" ]] && ! grep -Fxq "$required" REVISION; then
  echo "当前压测包缺少 $required" >&2
  exit 2
fi
cpus=$(python3 -B - "$count" <<'PYCPU'
import os, sys
from pathlib import Path

if sys.version_info < (3, 8):
    sys.exit("需要 Python 3.8 或更新版本")
allowed = sorted(os.sched_getaffinity(0))
count = int(sys.argv[1])
if count > len(allowed):
    sys.exit(f"请求 {count} 个逻辑 CPU，当前进程仅允许 {len(allowed)} 个，请减小参数")
# Prefer one thread per physical core before adding SMT siblings.
first, extra, seen = [], [], set()
for cpu in allowed:
    try:
        group = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list").read_text().strip()
    except OSError:
        group = str(cpu)
    (extra if group in seen else first).append(cpu)
    seen.add(group)
print(",".join(map(str, (first + extra)[:count])))
PYCPU
)
taskset -c "$cpus" true
echo "逻辑 CPU 数量 $count，编号 $cpus，nice +10"
if [[ $mode == check ]]; then
  df -h .
  echo "OK"
  exit 0
fi
out="results/$1-$(date +%Y%m%d-%H%M%S)"
mkdir -p results
echo "$out"
if [[ $mode == put32 ]]; then
  taskset -c "$cpus" nice -n 10 python3 -Bu tests/bench/run.py --put-32 --output "$out" 2>&1 | tee "$out.log"
  python3 -B tests/bench/report.py "$out"
  cat "$out/report.md"
else
  taskset -c "$cpus" nice -n 10 python3 -B tests/bench/compare.py "$out" "$mode" 2>&1 | tee "$out.log"
fi
if [[ "$mode" == profile* ]]; then
  taskset -c "$cpus" nice -n 10 python3 -B tests/bench/write_trace.py "$out" | tee -a "$out.log"
fi
echo "$out/report.md"
tar -czf "$out.tar.gz" --exclude="$out/baseline" "$out" "$out.log"
echo "回传结果 $out.tar.gz"
