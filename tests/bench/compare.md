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
