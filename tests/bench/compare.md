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
