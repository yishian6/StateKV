# StateKV

StateKV 是一个面向 Linux 的 C++17 分布式键值存储项目，目标是在固定三节点上用 Raft 提供强一致的读写和 CAS。日常开发在 `dev_zjh` 分支进行。

## V4 依赖集成验证

C++17 验收程序位于 `tests/m0`，默认关闭。需要本地安装前缀 `third_party/install` 中的 brpc 1.18.0、RocksDB 10.6.2、NuRaft 3.0.0，以及 `third_party/NuRaft-3.0.0/examples` 源码。本机验证使用 Protobuf 3.6.1。自定义位置可设置 `STATEKV_DEPS` 和 `NURAFT_EXAMPLES`。

```bash
cmake --preset release -DSTATEKV_BUILD_M0=ON
cmake --build --preset release --target statekv_m0 -j2
ctest --test-dir build/release -R statekv_m0 -V
```

`statekv_m0_raft` 验证单节点内存日志的异步提交与快照。`statekv_m0` 在同一个程序中依次验证 NuRaft 和 brpc 回环写库，再由另一进程只读重开 RocksDB。两条路径独立运行，RPC 请求尚未经过 Raft。

三个构建预设均默认使用 2 个并行任务。切换到 `debug-tsan` 时，联合测试会把以 PIC 编译的 `libbrpc.a` 单独链接为 `libm0_brpc.so`。仅该测试使用 `tests/m0/brpc-tsan.supp` 排除从这个未插桩库内部发起的拦截调用。StateKV 服务、回调及生成的 Protobuf 代码仍开启 TSan。独立的 NuRaft 测试不链接 brpc。要查看未过滤的第三方报告，可在未设置 `TSAN_OPTIONS` 的环境中运行 `python3 tests/m0/run.py build/debug-tsan/tests/m0/statekv_m0`。

## 原生 Raft 实现进度

- **P0 已完成**。内存 KV 状态机支持 Get、Put、Delete、CAS 和 Noop。写入使用全局日志索引作为 revision，客户端重试按请求 ID 去重。快照保存应用索引、键值和去重结果，恢复时校验 CRC32。
- **P1 已完成**。`RaftLog` 负责快照偏移后的逻辑索引、限量切片、冲突后缀替换与压缩；`RaftCore` 完成随机化选举、心跳、投票与任期持久化、`AppendEntries` 冲突回退、仅当前任期日志多数派提交、新 Leader Noop、有序 apply，以及阈值快照与分块 `InstallSnapshot`。
- **确定性模拟已建立**。`tests/simulation` 用可推进时钟、固定种子网络（延迟/丢包/重复/乱序/分区）和内存 Storage 驱动三节点，覆盖 R01–R10、快照追赶与 100 个固定种子混沌测试；全程检查“同任期至多一主、已提交日志不被覆写、同索引应用内容一致”。
- **P2 已完成**。新增 `WalCodec`、`Manifest`、`SnapshotStore`、`WalStorage`：单 WAL 文件、HardState/日志批次 fdatasync、尾部截断恢复、中段损坏拒启、代际快照原子发布、受限临时文件接收 `InstallSnapshot`，以及 `wal_dump`。S01–S05 全部通过，真实 `WalStorage` 的落后副本可安装快照并追平。

- **P3 网络层**。Boost.Asio 已支持 TCP 分帧、异步长连接、按连接匹配 RPC、超时重连和有界写队列。

- **P3 服务端组装**。每个 Node 独占一组 I/O 和 Raft 线程，使用独立的客户端与共识队列。集成测试通过本机 TCP 连接三个进程内节点和独立 WAL 目录。

- **P3 三进程集群**。提供服务端、CLI、启停脚本及 Leader 崩溃后重新选主的进程级测试。默认仅用于本机实验，尚无认证、TLS 或自动寻主 SDK。

## 磁盘恢复与排查

启动时以 `manifest` 指定的代为准。若它缺失，只有无代文件的目录或仅含完整初始空 `wal.0` 的目录可以自动初始化。已有投票、日志、其他代或损坏数据时节点拒绝启动。排查时请保留原目录，避免手工删除 WAL 或拼接不同代的文件。

构建后可用 `./build/debug-asan/statekv-wal-dump <数据目录>` 离线检查当前代。工具只读，遇到损坏会返回非零退出码。

## 构建与测试

需要 Linux、支持 C++17 和 Sanitizer 的编译器、CMake 3.20+、Ninja、Boost.Asio、Python 3.8+、Protobuf 编译器及开发库、GoogleTest 和 spdlog。Ubuntu 24.04 可安装以下依赖：

```bash
sudo apt-get update
sudo apt-get install -y g++ cmake ninja-build python3 libboost-dev protobuf-compiler libprotobuf-dev libgtest-dev libspdlog-dev
git clone --branch dev_zjh https://github.com/yishian6/StateKV.git
cd StateKV
cmake --preset debug-asan
cmake --build --preset debug-asan -j2
ctest --preset debug-asan --output-on-failure --no-tests=error
```

将上述三条构建和测试命令中的预设分别替换为 `debug-tsan` 或 `release`，可运行线程检测或发布配置验证。构建产物位于 `build/<预设名>/`。

## 启动本机三节点

从仓库根目录执行。默认使用 [cluster.textproto](config/cluster.textproto)，节点编号为 1、2、3，KV 端口为 7101–7103，共识端口为 7201–7203。三个进程启动完成后还需要等待选举。

```bash
./scripts/start_cluster.sh
cli=./build/debug-asan/statekv-cli
"$cli" --node 1 get demo
```

若返回 `KV_STATUS_NOT_LEADER`，按 `leader_hint` 指定的节点重试。选举期间提示可能为空。以下示例假设 Leader 是节点 2，CAS 要使用刚读到的实际 revision。

```bash
leader=2
"$cli" --node "$leader" put demo first
"$cli" --node "$leader" get demo
# 若上一步返回 revision=5
"$cli" --node "$leader" cas demo 5 second
"$cli" --node "$leader" delete demo
./scripts/stop_cluster.sh
```

- 默认每次调用使用新客户端 ID，去重表最多保留 1024 个客户端。连续使用时可指定 `--client-id demo-client --request-id 1`，按客户端从 1 连续编号。GET 和 CAS 冲突同样占用编号。结果未知时用原编号和相同参数重试。
- CLI 成功退出码为 0，业务非成功为 3，参数或通信错误为 1。连接失败或超时不能证明已发送的写入未生效。
- 脚本支持 `--bin-dir build/release`、`--config FILE` 和 `--run-dir DIR`。启动与停止使用相同参数。CLI 使用自定义配置时同样传入 `--config FILE`。相对 data_root 按配置文件所在目录解析。
- 默认日志与 PID 记录在 `data/run/`，节点数据在 `data/node1/` 至 `data/node3/`。重复启动会跳过已有进程，停止保留磁盘数据。每个目录同时只允许一个 WalStorage 写入者。
- 前台运行单个进程可执行 `./build/debug-asan/statekv-server --config config/cluster.textproto --node 1`。脚本仅管理自己记录的进程。
- 使用 `ctest --preset debug-asan -R statekv_process_cluster -V` 复现故障切换。测试使用独立临时目录和动态回环端口，强制终止测试集群的 Leader 并验证重选、重试、写入及副本恢复。

## 代码入口

| 位置 | 职责 |
| --- | --- |
| [include/statekv/common/](include/statekv/common/) | 公共类型、可注入时钟、状态值、CRC32 和文件描述符所有权 |
| [include/statekv/kv/](include/statekv/kv/) 与 [src/kv/](src/kv/) | KV 应用、去重和快照 |
| [include/statekv/raft/](include/statekv/raft/) 与 [src/raft/](src/raft/) | Raft 日志与存储、传输接口 |
| [proto/](proto/) | KV 请求与响应、Raft 消息及快照编码 |
| [tests/unit/](tests/unit/) | 公共组件、协议、KV 与 RaftLog 单元测试 |
| [tests/simulation/](tests/simulation/) | Fake 三件套、SimCluster 不变量检查、R01–R10 与混沌测试 |
| [include/statekv/storage/](include/statekv/storage/) 与 [src/storage/](src/storage/) | WAL Codec、Manifest、快照文件与 WalStorage |
| [tests/storage_fault/](tests/storage_fault/) | S01–S05 磁盘恢复与快照发布故障注入 |
| [src/net/](src/net/) 与 [src/server/](src/server/) | TCP RPC、双线程调度、KV 服务 |
| [apps/](apps/) 与 [scripts/](scripts/) | 配置解析、服务端、CLI、集群管理 |
| [tests/integration/](tests/integration/) | 真实 TCP、背压、三进程故障转移 |
| [tools/](tools/) | `statekv-wal-dump` 离线检查工具 |

## 持续集成与发布

分支推送和 Pull Request 会运行 ASan/UBSan 与 TSan 检查。推送 `v*` 标签且检查通过后，工作流会用 Release 预设构建、测试并将源码归档发布到 GitHub Releases。研发设计文档放在本地 `docs/`，由 Git 忽略规则和 CI 检查保护。

代码约束与开发流程见 [AGENTS.md](AGENTS.md)，工作流定义见 [GitHub Actions 配置](.github/workflows/ci.yml)。
