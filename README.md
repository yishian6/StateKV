# StateKV

StateKV 是一个面向 Linux 的 C++17 分布式键值存储项目，目标是在固定三节点上用 Raft 提供强一致的读写和 CAS。日常开发在 `dev_zjh` 分支进行。

## 当前进度

- **P0 已完成**。内存 KV 状态机支持 Get、Put、Delete、CAS 和 Noop。写入使用全局日志索引作为 revision，客户端重试按请求 ID 去重。快照保存应用索引、键值和去重结果，恢复时校验 CRC32。
- **P1 已完成日志基础**。RaftLog 支持逻辑索引查询、限量切片、冲突后缀替换、压缩和恢复，并保护已提交前缀。Storage 和 Transport 的接口已经定义。确定性集群模拟、选举、复制和提交仍在开发路线中。

当前可以构建静态库并运行单元测试。三节点服务进程和 CLI 会随网络集成阶段交付。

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

## 持续集成与发布

分支推送和 Pull Request 会运行 ASan/UBSan 与 TSan 检查。推送 `v*` 标签且检查通过后，工作流会用 Release 预设构建、测试并将源码归档发布到 GitHub Releases。研发设计文档放在本地 `docs/`，由 Git 忽略规则和 CI 检查保护。

代码约束与开发流程见 [AGENTS.md](AGENTS.md)，工作流定义见 [GitHub Actions 配置](.github/workflows/ci.yml)。
