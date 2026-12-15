# StateKV

StateKV 是一个面向 Linux 的 C++17 分布式键值存储项目，目标是在固定三节点上用 Raft 提供强一致的读写和 CAS。日常开发在 `dev_zjh` 分支进行。

## 当前进度

- **P0 已完成**。内存 KV 状态机支持 Get、Put、Delete、CAS 和 Noop。写入使用全局日志索引作为 revision，客户端重试按请求 ID 去重。快照保存应用索引、键值和去重结果，恢复时校验 CRC32。
- **P1 已完成**。`RaftLog` 负责快照偏移后的逻辑索引、限量切片、冲突后缀替换与压缩；`RaftCore` 完成随机化选举、心跳、投票与任期持久化、`AppendEntries` 冲突回退、仅当前任期日志多数派提交、新 Leader Noop、有序 apply，以及阈值快照与分块 `InstallSnapshot`。
- **确定性模拟已建立**。`tests/simulation` 用可推进时钟、固定种子网络（延迟/丢包/重复/乱序/分区）和内存 Storage 驱动三节点，覆盖 R01–R10、快照追赶与 100 个固定种子混沌测试；全程检查“同任期至多一主、已提交日志不被覆写、同索引应用内容一致”。
- **P2 已完成**。新增 `WalCodec`、`Manifest`、`SnapshotStore`、`WalStorage`：单 WAL 文件、HardState/日志批次 fdatasync、尾部截断恢复、中段损坏拒启、代际快照原子发布、受限临时文件接收 `InstallSnapshot`，以及 `wal_dump`。S01–S05 全部通过，真实 `WalStorage` 的落后副本可安装快照并追平。

当前产物是静态库、测试与离线工具，不包含真实网络进程。快照接收完成后仍会一次性读入完整快照交给存储发布，属于 P3 可优化的峰值内存问题；三节点 Server/CLI 由 P3 交付。

## 磁盘恢复与排查

详细设计见 [P2 技术详解：从 Raft 持久化到崩溃恢复](docs/P2-storage-technical.md)。

启动时以 `manifest` 指定的代为准。若它缺失，只有无代文件的目录或仅含完整初始空 `wal.0` 的目录可以自动初始化。已有投票、日志、其他代或损坏数据时节点拒绝启动。排查时请保留原目录，避免手工删除 WAL 或拼接不同代的文件。

构建后可用 `./build/debug-asan/statekv-wal-dump <数据目录>` 离线检查当前代。工具只读，遇到损坏会返回非零退出码。

## 构建与测试

需要 Linux、支持 C++17 和 Sanitizer 的编译器、CMake 3.20+、Ninja、Protobuf 编译器及开发库、GoogleTest 和 spdlog。Ubuntu 24.04 可安装以下依赖：

```bash
sudo apt-get update
sudo apt-get install -y g++ cmake ninja-build protobuf-compiler libprotobuf-dev libgtest-dev libspdlog-dev
git clone --branch dev_zjh https://github.com/yishian6/StateKV.git
cd StateKV
cmake --preset debug-asan
cmake --build --preset debug-asan -j
ctest --preset debug-asan --output-on-failure --no-tests=error
```

将上述三条构建和测试命令中的预设分别替换为 `debug-tsan` 或 `release`，可运行线程检测或发布配置验证。构建产物位于 `build/<预设名>/`。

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
| [tools/](tools/) | `statekv-wal-dump` 离线检查工具 |

## 持续集成与发布

分支推送和 Pull Request 会运行 ASan/UBSan 与 TSan 检查。推送 `v*` 标签且检查通过后，工作流会用 Release 预设构建、测试并将源码归档发布到 GitHub Releases。研发设计文档放在本地 `docs/`，由 Git 忽略规则和 CI 检查保护。

代码约束与开发流程见 [AGENTS.md](AGENTS.md)，工作流定义见 [GitHub Actions 配置](.github/workflows/ci.yml)。
