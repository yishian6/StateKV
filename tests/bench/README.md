# StateKV 三节点默认配置压测

在仓库根目录使用已备好 V4 依赖的 Linux 环境。压测专用 HdrHistogram_c 0.11.8 固定为提交 `8dcce8f68512fca460b171bccc3a5afce0048779`。只有启用 `STATEKV_BUILD_BENCH` 时才查找它。使用本地依赖前缀，不改变服务端链接。

```bash
export PYTHONPATH=.tools PATH="$PWD/.tools/bin:$PATH"
git clone --depth 1 --branch 0.11.8 https://github.com/HdrHistogram/HdrHistogram_c.git third_party/HdrHistogram_c
git -C third_party/HdrHistogram_c rev-parse HEAD
cmake -S third_party/HdrHistogram_c -B build/hdr -DHDR_HISTOGRAM_BUILD_PROGRAMS=OFF \
  -DCMAKE_INSTALL_PREFIX="$PWD/third_party/install" -DCMAKE_BUILD_TYPE=Release
cmake --build build/hdr -j2 --target install
cmake --preset release -DSTATEKV_BUILD_BENCH=ON -DSTATEKV_BUILD_M0=ON
cmake --build --preset release -j2
ctest --preset release -R '^statekv_bench_' --output-on-failure --no-tests=error
python3 -B tests/bench/run.py --smoke --output build/b2-smoke
python3 -B tests/bench/report.py build/b2-smoke
```

正式采样使用新的输出目录。关闭其他高负载任务，预留构建、预填、快照、故障验证和结果文件所需空间。脚本仅控制自己启动的本机三进程，使用自动分配的回环端口。服务和负载程序均使用 Release 构建。不要把调试构建的短跑用于性能结论。

```bash
python3 -B tests/bench/run.py --output build/b2-full
python3 -B tests/bench/report.py build/b2-full
```

只复核默认写入路径时，使用 `python3 -B tests/bench/run.py --put-32 --output build/put32`，然后运行 `python3 -B tests/bench/report.py build/put32`。该模式按正式参数跑两轮 Put-32，跳过杀主，不能代替完整矩阵。报告按记录的模式核对每一轮的名称和编号。

续跑时保留原来的模式参数，向采样命令追加 `--continue-matrix`。先把中断的 live 和未完成轮次移到输出目录下的 interrupted 子目录。脚本核对服务端、客户端、辅助工具、CMakeCache.txt、run.py 和 provenance.py 的 SHA-256。旧结果缺少摘要或版本不一致时，请使用新的输出目录。每轮通过全部检查后才原子发布 `complete.json`，续跑和报告均要求此标记，核对负载、并发数和最后两次三副本进度。故障注入前会直连原 Leader 执行 Get，无法确认时该轮作废。实际目标记录在 events.csv 的 victim 列。

- 首次引导后用 16 个独立客户端写入 10 万个 16 B 键。值由固定种子生成，256 B。正常停机后保存三节点目录，每轮复制同一份基线到 live。每轮停机后离线比对三副本，成功后清理本轮 live，保留原始基线、配置和日志。启动检查三端口、Get和主节点稳定性，不清空 OS 缓存。
- 按服务端默认配置启动。扩展构建开启组提交、Apply 8、Follower 合批、ReadIndex 和后台快照，原版 NuRaft 构建使用基线配置。纯 Put 和纯 Get 各跑 1、8、32 并发，另跑 32 并发混合负载，Get 概率 80%。各组交替运行三轮，每轮预热 30 秒，采样 120 秒。
- 每个客户端使用一个同步调用线程，`--threads` 控制 brpc 的 bthread 并发度。每次请求的总预算 2000 ms，最多额外尝试 2 次。重试复用完全相同的请求。遇到 NOT_LEADER 时，未访问过的有效提示可直接跟进。缺失、越界或循环提示触发轮询和退避，默认两次重试分别最多等待 5 ms 和 10 ms，计入总预算。错误明细记录 leader_hint。跨版本比较时应核对客户端哈希，避免将退避导致的失败次数变化归因于服务端。最终失败的写序列停用，后续使用新的客户端身份，避免未知结果导致跳号。服务端去重身份数量受 1024 上限约束。
- 故障实验五轮，每轮单写客户端完成请求后停 20 ms，稳定运行 60 秒后强杀 Leader，继续发压至第 181 秒，再重启原 Leader。故障时的每次写使用不同的键。读回所有已确认写的值和版本，再正常停机比对三副本。控制进程的探测耗时包含 RPC 及探测间隔，不代表 NuRaft 内部选举耗时。校验阶段的读不计入压测速率。
- 短跑只预填 1500 个键并运行一次混合负载和一次故障实验。只验证工具链。
- 控制程序使用 Linux 单调时钟。每轮独立保存 config.json、summary.json、timeline.csv、latency.hdr、errors.jsonl、resources.csv、replicas.txt。故障实验另外保存 events.csv、confirmed.csv 和 verification。confirmed.csv 用空格分隔键编号、版本、完成时刻（微秒）及节点编号。主目录 host.jsonl 保存设备和回环接口的原始计数。每秒还记录控制进程允许使用的各 CPU 的 cpu_ticks（/proc/stat 前八项）及整机 pressure_us（Linux PSI 累计等待微秒）。按相邻样本做差，结合 timeline.csv 定位慢窗口。PSI 缺项表示内核未提供或无法读取，整机压力可能来自其他任务。热身阶段错误也会记录，按 clock 中的采样起点过滤。
- timeline.csv 中 completed_ok 按完成时刻归属，其他列按首次发起时刻归属。失败率按发起批次排空后的最终失败数计算。延迟量程 1 微秒至 60 秒，3 位有效数字，越界中止。HdrHistogram 的 get_all、put_all 含失败，get_ok、put_ok 只含成功。预填和验证按数量终止，仅使用完成数校验，不使用其固定窗口 QPS。
- report.md 列出每轮样本、分位数和跨轮范围。单机共享磁盘、闭环客户端和固定配置限制了结论范围。未直接测量各阶段内部耗时，不能据此归因于某次 fsync、某个线程或某个库。

## 独立调用负载程序

仅针对已经预填同一键空间的隔离集群运行。工作负载会修改数据，节点地址必须按 1、2、3 号顺序排列。同一数据目录重复运行相同工作负载会复用去重身份，因此正式实验必须使用上述控制脚本恢复基线。

```bash
build/release/tests/bench/kv_bench \
  --nodes=127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103 \
  --mode=closed --clients=32 --threads=4 --workload=put \
  --keys=100000 --key-bytes=16 --value-bytes=256 --seed=42 \
  --warmup-sec=30 --duration-sec=120 --deadline-ms=2000 \
  --max-retries=2 --output=build/b2-single
```

## 独立 WAL 组提交实验

`wal_bench` 只依赖自研 WAL 和基准统计库。适用于 Release 或 RelWithDebInfo。生产节点仍调用单条同步追加。以下命令在仓库根目录执行，输出目录必须尚不存在。

```bash
export PYTHONPATH="$PWD/.tools" PATH="$PWD/.tools/bin:$PATH"
cmake --preset release -DSTATEKV_BUILD_BENCH=ON
cmake --build --preset release --target wal_bench statekv_wal_tests statekv_wal_fault_tests -j2
ctest --preset release -R '^statekv_wal' --output-on-failure --no-tests=error
out=$(mktemp -d build/wal-bench-XXXXXX)
for i in 1 2 3; do
  build/release/tests/bench/wal_bench "$out/run-$i" 1024 > "$out/$i.csv" || break
done
```

每轮以相同顺序写入三份独立 WAL，载荷 256 B，单生产者保持最多 32 个未完成请求。唯一变量为每批条数上限 1、8、32。三组共用相同队列，1 条组立即封批。每组结束后重新打开并核对日志条数和所有载荷，退出码为零才采信结果。

- `syncs` 通过链接器包装计数实际成功的 fdatasync，保留真实刷盘。其耗时不包含段切换时额外的 fsync。吞吐分母含提交和等待，不含建库、关闭及重开校验。
- `observed_*` 是从提交到生产者按序取回结果的耗时，包含排队、凑批、IO 和调度。单位为微秒。不能直接当作单次刷盘耗时或集群 RPC 延迟。
- `GroupCommitWriter` 独占一个 WAL，等待队列最多 128 条、载荷合计 1 MiB。单批最多 32 条、载荷合计 256 KiB。200 微秒从最早请求入队起算，只约束主动凑批，低负载无需下一条请求唤醒。关闭时停止接入并排空。
- 同段记录共享数据同步，封口前先同步旧段。每条记录仍有独立索引和 CRC。跨段失败后可能恢复出完整前缀，失败批次不会返回成功索引。不要将本实验视作 NuRaft 复制或多数派确认的证明。

## 三节点快速对照包

在仓库根目录用最新 Release 构建（含 bench）执行 `bash tests/bench/package_compare.sh`。打包机需要 gcc、strip、patchelf 和包含 lib、licenses 及 SHA256SUMS 的已解压运行包（默认 `build/archives/m4/statekv-m46-recheck`，也可用首个参数指定）。仅复用依赖与许可文件，无需打包历史服务端。quick（默认）和 apply 使用同一份 build/release 产物。profile 仍使用独立的 build/write-trace 诊断构建。请先核对归档和构建版本。

打包前检查工作区。包内 working-tree.patch 记录构建与测试目录下的已跟踪改动，并包含未跟踪的源码、构建脚本和补丁。

上传 `build/dist/statekv-quick.tar.gz` 和同名 .sha256 文件。服务器无需编译。用法见 [快速对照](compare.md)。解压后运行 `bash run.sh put32 8` 可复核默认写入路径，不加载计数库。quick、apply 和 profile 从基线配置启动，仅用于分项诊断。

## 本地快速回归

先按本文开头的命令配置 Release 和基准依赖。在仓库根目录执行，输出目录必须是新目录。

```bash
export PYTHONPATH=.tools PATH="$PWD/.tools/bin:$PATH"
python3 -B tests/bench/local.py build/local-perf/base
python3 -B tests/bench/local.py build/local-perf/next --against build/local-perf/base
# 可选，单独采样 Apply，需安装 gprof
python3 -B tests/bench/local.py build/local-perf/profile --profile
```

每次限制在当前可用的前两个逻辑 CPU，先增量构建并运行核心专项，再串行运行以下测试。

- Apply 每种批量预热 256 条、采样 1024 条，三轮取中位数。保留同步写、重启、前缀和重复请求校验。P99 为整批延迟。
- WAL 每种合批上限提交 1024 条，重启后逐条比对。上限是配置值，实际合批参考 entries_sync。
- 三节点共用一份 1500 键预填副本，分别执行 Put、Get、Mixed 各 8 并发，预热 2 秒、采样 6 秒。停机比对三副本，校验请求计数。短窗口只适合筛查明显回退。

查看 report.md 和原始 CSV。变化按本轮相对基线计算，吞吐越高越好，延迟越低越好。比较要求主机、CPU、nice、输出设备、客户端、构建缓存和运行脚本匹配。保留 environment.json 与 working.diff 便于复核。失败时不生成可复用的 metrics.json。

独立采样使用 build/local-gprof 和完整 Apply 负载。hotspots.txt 包含初始化、输入构造和重启阶段的 CPU 样本，无法衡量阻塞等待。刷盘等待参考普通构建的 sync_us_per_op。采样构建的吞吐不参与比较。
