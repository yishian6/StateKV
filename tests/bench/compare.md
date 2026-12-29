# StateKV 三节点快速对照

DSS8440，Ubuntu 20.04 x86_64，Python 3.8+，普通用户即可。在新目录解压，路径不要包含空格。请预留 10 GiB 空间，不要并行启动其他压测。

```bash
bash run.sh check
bash run.sh smoke
bash run.sh quick
```

check 验证文件和运行库。smoke 默认两个逻辑 CPU，四组各采样 3 秒。quick 默认从允许集合选 8 个逻辑 CPU，优先不同物理核，固定亲和性，非独占，nice +10。可用第二个参数调整数量。按 Ctrl+C 中止，失败现场保留在 results 下。每次启动新建目录。

quick 预计 20–35 分钟。修复版 M4 预填充 10 万键并核对三副本，逐轮复制该基线。每个并发度对比 M4 复测版、M5 默认、M5 --single-mutex 单锁逐条、M5 --group-commit。共用 M5 客户端，16 B 键、256 B 值、Put 并发 1/8/32，各预热 10 秒采样 80 秒。四组均加载包内计数库，调用原始同步函数。每轮顺序轮换，单轮诊断不用于正式容量验收。

每轮 sync.json 保存采样窗内初始主节点 WAL 同步次数及受理批大小分布。大小 1 表示单条，M4 无批次计数。换主轮次不可用于比较。

完成后查看 results/quick-*/report.md，回传对应 quick-*.tar.gz 即可。结果包包含机器信息、配置、命令参数、服务日志、各轮计数和直方图，不含预填充数据库。

## M5-D 快照对照

包含 statekv-server-m5c 的双版本包支持 `bash run.sh snapshot 8`。同一份 M5-C 预填充的 10 万键基线，M5-C 和 M5-D 各跑三轮 Put-32，交替先后顺序，每轮预热 10 秒采样 80 秒。仅使用默认逐条同步。约需 12–20 分钟。检查 report.md 中的失败、换主、P99.9 和低吞吐秒。换主或没有快照的轮次不用于快照收益判断。

各轮 snapshot.json 保存初始主节点采样内开始的快照、各阶段中位数和低吞吐秒。重叠计算包含从预热跨入采样的快照。M5-D 的 previous_us 包含旧代校验，checkpoint_us 包含目录准备及 Checkpoint 创建，verify_us 为新副本只读校验，inventory_us 包含文件清点、CRC 和文件同步，manifest_us 包含目录同步及清单发布，sender_us 包含发送端打开和复核。上述阶段位于 publish_us 内。callback_us 包含压缩，三节点日志中的 raft_compact 另记边界准备与 WAL 重写耗时。

## 单条提案分段计时

仓库根目录执行以下命令，第三个打包参数 profile 使用独立诊断构建。运行时仅 trace 组开启事件采集。普通构建默认关闭 STATEKV_WRITE_TRACE。

```bash
cmake --preset release -B build/write-trace -DSTATEKV_WRITE_TRACE=ON -DSTATEKV_BUILD_BENCH=ON
cmake --build build/write-trace -j2
bash tests/bench/package_compare.sh build/archives/m4/statekv-m46-recheck '' profile
```

解压后运行 `bash run.sh profile-smoke 2` 验证关联，或 `bash run.sh profile 8` 跑 Put-8、Put-32、Mixed-32（约八成 Get）。各跑一次关闭和开启采集的对照，默认逐条同步。每个节点的计数库最多分配 600 万条事件，约 192 MB，仅初始 Leader 记录。节点退出时保存 .events，若采集超限则该轮失败。可在包内执行 `python3 tests/bench/write_trace.py results/对应目录` 重算。

各 trace 轮的 stages.json 按入队时间选择请求，分 steady 和 snapshot（从入队到队列完成与主节点快照发布或回调区间重叠）。统计均值、P50、P95、P99、P99.9。时间单位为微秒，queue_depth 是入队后条数。混合负载的分段分布包含读写，客户端各自延迟见 summary.json。

- queue 为入队至取出，dispatch 包含编码和进入 WAL 追加前的等待。append 包含编码、写盘和首次同步，precommit 为追加完成到批末同步开始，flush 为批末同步。
- first_ack 从批末同步结束至首次收到覆盖该索引的成功跟随者响应。ack_to_apply 包括 NuRaft 判断提交、唤醒、取日志、等待前序应用及解码。确认事件只用于计时，提交由 NuRaft 判定。
- prepare 为应用开始至 RocksDB 写入，db_write 为同步 Write 调用，apply_tail 为 Write 返回到 apply 完成，finish 为后续回调到队列释放额度。server 从入队到释放额度，不含网络和 brpc 回包。各阶段分位数不能直接相加。
- replication 单独统计采样窗内的复制读取批大小和读取耗时，不累加进 server。分析仅适用于无换主、无请求失败且日志索引稳定的单条路径。计时开关差异包含单轮波动。

### 应用线程分解

- prior_apply_wait 是首个确认至前一条应用结束的重叠时间，下限为零。after_prior_apply 是确认和前序应用均完成后到本条应用开始的时间。两者之和为 ack_to_apply。observed_pending_before 统计确认时已观测到的尚未完成应用的前序日志条数。缺失前一索引的记录不计入这些统计。
- apply_cycle 是相邻两次应用结束的间隔。apply_gap 从上一条应用结束到本条应用开始。新诊断包按顺序细分 gap，previous_tail 包括前一条的结果处理和快照检查，next_fetch 从 NuRaft StateMachineExecution 回调至下一次 entry_at（包含可能的等待提交或唤醒），entry_lock 为等待 DiskLogStore 互斥锁，entry_read 为锁内范围校验和读取，decode_dispatch 为读取完成到解码完成。用应用线程本地的索引核对读取来源。
- gap 与 ack_to_apply 互有重叠，不能相加。回调和前序完成时间都不是 NuRaft 作出提交决定的时间。旧包没有 X/Y/Z 和 C 事件，只输出能从已有事件推导的统计。

### 独立状态机批量同步写

使用开启 STATEKV_BUILD_BENCH 的 Release 构建，在本机或具备相同依赖的服务器运行。参数必须是父目录已存在的新路径，程序保留每轮状态库。只在该基准中链接包装 fdatasync，统计应用线程的调用数和耗时。

```bash
cmake --preset release -DSTATEKV_BUILD_BENCH=ON
cmake --build build/release --target apply_bench -j2
taskset -c 0,1 nice -n 10 build/release/tests/bench/apply_bench ./apply-results > apply.csv
```

使用 32 个模拟客户端顺序号、4096 个循环覆盖的 16 字节键、256 字节值。单线程预先构造 Put，1 条走 apply，4/8/16/32 条走 applyBatch。每档三轮轮换次序，独立建库，预热 1024 条，计时 16384 条。每条校验状态和版本，关闭重新打开后核对进度、日志前缀和最后一条的去重结果。任一失败则退出，未完成的 CSV 不用于汇总。

qps 和 us_per_op 按命令计，batch_p99_us 是整批调用及结果检查时间的 P99。sync_us_per_op 为本线程同步耗时除以命令数。此测量没有等待组批、NuRaft、RPC、快照或三节点争盘，不代表线上吞吐和客户端延迟。

### 三节点批量应用对照

在已安装原版依赖的 Linux x86-64 仓库根目录运行以下命令。扩展构建使用 NuRaft 3.0.0 源码副本，安装到 third_party/install/nuraft-apply。原库保持不变。依赖 Boost.Asio、Boost.System、patch 和 Ninja。

```bash
bash patches/build_apply.sh
cmake --preset release -B build/apply -DSTATEKV_BATCH_APPLY=ON -DSTATEKV_BUILD_M0=ON -DSTATEKV_BUILD_BENCH=ON
cmake --build build/apply -j2
ctest --test-dir build/apply --no-tests=error --output-on-failure
bash tests/bench/package_compare.sh build/archives/m4/statekv-m46-recheck '' apply
```

在解压出的 statekv-apply 目录执行 bash run.sh apply 8。单个二进制依次轮换 --apply-batch 1、4、8 的次序，覆盖 Put-8、Put-32、Mixed-32。参数是上限，默认 1，不等待凑批。每轮 sync.json 的 applied 为采样窗内初始主节点成功应用的批大小与次数，不包含配置项。batches 仍指提案批次。应用对照表的合批占比按进入多条批次的业务日志数除以应用日志总数计算，均批大小含单条。仅在无换主时比较。每条件一次只能作为初筛。apply-smoke 2 用于短测。

NuRaft 仅从已提交且已预提交的连续业务日志取批，遇到配置项停止。批内同步写完成后按原索引分发结果，应用循环在批末更新进度并检查快照。暂停和自动快照检查最多后移至该批末尾。原版服务不支持此参数。不要对多条应用启用单条路径的 write_trace.py。
