# M4.6 同步三节点基线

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

续跑时向正式采样命令追加 `--continue-matrix`。先把中断的 live 和未完成轮次移到输出目录下的 interrupted 子目录。脚本核对服务端、客户端、辅助工具、CMakeCache.txt 和 run.py 的 SHA-256。旧结果缺少摘要或版本不一致时，请使用新的输出目录。每轮通过全部检查后才原子发布 `complete.json`，续跑和报告均要求此标记，核对负载、并发数和最后两次三副本进度。故障注入前会直连原 Leader 执行日志读，无法确认时该轮作废。实际目标记录在 events.csv 的 victim 列。

- 首次引导后用 16 个独立客户端写入 10 万个 16 B 键。值由固定种子生成，256 B。正常停机后保存三节点目录，每轮复制同一份基线到 live。每轮结束清理本轮 live，保留原始基线、配置和日志。启动检查三端口、日志读和主节点稳定性，不清空 OS 缓存。
- 同步分段 WAL、同步状态库、日志读、自动快照均保持开启。纯 Put 和纯 Get 各跑 1、8、32 并发，另跑 32 并发混合负载，Get 概率 80%。各组交替运行三轮，每轮预热 30 秒，采样 120 秒。
- 每个客户端使用一个同步调用线程，`--threads` 控制 brpc 的 bthread 并发度。每次请求的总预算 2000 ms，最多额外尝试 2 次。重试复用完全相同的请求。最终失败的写序列停用，后续使用新的客户端身份，避免未知结果导致跳号。服务端去重身份数量受 1024 上限约束。
- 故障实验五轮，每轮单写客户端完成请求后停 20 ms，稳定运行 60 秒后强杀 Leader，继续发压至第 181 秒，再重启原 Leader。故障时的每次写使用不同的键。读回所有已确认写的值和版本，再正常停机比对三副本。控制进程的探测耗时包含 RPC 及探测间隔，不代表 NuRaft 内部选举耗时。校验阶段的读不计入压测速率。
- 短跑只预填 1500 个键并运行一次混合负载和一次故障实验。只验证工具链。
- 控制程序使用 Linux 单调时钟。每轮独立保存 config.json、summary.json、timeline.csv、latency.hdr、errors.jsonl、resources.csv。故障实验另外保存 events.csv、confirmed.csv、verification 和 replicas.txt。confirmed.csv 用空格分隔键编号、版本、完成时刻（微秒）及节点编号。主目录 host.jsonl 保存设备和回环接口的原始计数。热身阶段错误也会记录，按 clock 中的采样起点过滤。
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
