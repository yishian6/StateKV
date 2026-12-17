# StateKV

StateKV 是一个面向 Linux 的 C++17 分布式键值存储项目，目标是在固定三节点上用 Raft 提供强一致的读写和 CAS。日常开发在 `dev_zjh` 分支进行。

当前开发路线为 **V4**：NuRaft + brpc + RocksDB + 自研分段 WAL。旧的原生 Raft 实现已从 `dev_zjh` 移除，完整代码保留在 `native-raft` 分支作为归档，不再作为开发基线。

## 当前进度

- **M0 依赖集成验证已完成**：NuRaft、brpc、RocksDB 和 Protobuf 能在同一构建中链接、启动、退出，并记录了异步提交、回调线程、刷盘钩子和快照的接口契约。
- **M1 状态机与 brpc 入口已完成（单进程直接 apply）**：命令编码、CAS 语义、写去重、client 容量、同批持久化，以及 Read/Mutate 校验、有界队列、唯一完成权、响应丢失重试、并发 CAS 和关停排空均已实现。单元测试位于 `tests/unit/`，brpc 集成测试位于 `tests/integration/`。设计细节见本地 `docs/StateKV-v4.0.md`；服务端独立进程入口与服务端超时/Pending 表留待 M2。

## M1 运行约定

- Key 限 1–256 字节，value 最大 64 KiB，client_id 最大 128 字节。写请求必须带非空 client_id，写序号从 1 开始。读请求序号固定为 0。
- 队列满返回 `BUSY`。发生内部存储或命令错误后，服务关闭接入，排队请求与新请求返回 `UNAVAILABLE`。业务冲突、重复请求和未找到键仍正常推进应用进度。
- **本地 state_db 记录版本已升至 2**。去重记录使用规范化命令的 SHA-256 摘要。旧版只保留 CRC32，无法从摘要反推原命令。程序会拒绝打开旧格式库。请保留旧库并为新版选择新目录，需要保留业务状态时应先从完整原始命令序列重建并验证。

## V4 依赖与 M0 验证

C++17 的 M0 验收程序位于 `tests/m0`，默认关闭。需要本地安装前缀 `third_party/install` 中的 brpc 1.18.0、RocksDB 10.6.2、NuRaft 3.0.0，以及 `third_party/NuRaft-3.0.0/examples` 源码。本机验证使用 Protobuf 3.6.1。自定义位置可设置 `STATEKV_DEPS` 和 `NURAFT_EXAMPLES`。

```bash
cmake --preset release -DSTATEKV_BUILD_M0=ON
cmake --build --preset release --target statekv_m0 statekv_m0_raft -j2
ctest --test-dir build/release -R 'statekv_m0' -V
```

`statekv_m0_raft` 验证单节点内存日志的异步提交与快照。`statekv_m0` 在同一个程序中依次验证 NuRaft 和 brpc 回环写库，再由另一进程只读重开 RocksDB。两条路径独立运行，RPC 请求尚未经过 Raft。

三个构建预设均默认使用 2 个并行任务。切换到 `debug-tsan` 时，联合测试会把以 PIC 编译的 `libbrpc.a` 单独链接为 `libm0_brpc.so`。仅该测试使用 `tests/m0/brpc-tsan.supp` 排除从这个未插桩库内部发起的拦截调用。StateKV 服务、回调及生成的 Protobuf 代码仍开启 TSan。独立的 NuRaft 测试不链接 brpc。要查看未过滤的第三方报告，可在未设置 `TSAN_OPTIONS` 的环境中运行 `python3 tests/m0/run.py build/debug-tsan/tests/m0/statekv_m0`。

## 构建

需要 Linux、支持 C++17 和 Sanitizer 的编译器、CMake 3.20+、Ninja、OpenSSL 开发库（≥ 1.1.1，系统库，不放入本地前缀）、pkg-config 和 Python 3.8+。默认开启 V4 目标，需要本地依赖前缀 `third_party/install` 中的 Protobuf 3.6.1、RocksDB 10.6.2、brpc 1.18.0 和 GoogleTest；不安装依赖时可用 `-DSTATEKV_BUILD_V4=OFF` 只构建公共基础库。brpc 集成测试在 ASan/UBSan 与 Release 下构建；TSan 只覆盖自有线程模块与 M0 验收，原因见 `AGENTS.md` 与本地 `docs/M1-progress.md`。

```bash
git clone --branch dev_zjh https://github.com/yishian6/StateKV.git
cd StateKV
cmake --preset debug-asan
cmake --build --preset debug-asan -j2
ctest --preset debug-asan --output-on-failure
```

如果旧构建缓存仍指向系统库，先核对本地依赖前缀，再运行 `cmake --preset debug-asan -U'Protobuf_*' -U'GTEST_*'` 重新查找。

将预设替换为 `debug-tsan` 或 `release` 可切换线程检测或发布配置，构建产物位于 `build/<预设名>/`。本机系统 `ctest` 3.16 不支持 `--preset` 且会静默报告 0 个测试，需要使用 CMake 3.20+ 自带的 `ctest`；本仓库的 `.tools/bin/ctest` 需配合 `PYTHONPATH=.tools`。

## 目录结构

| 位置 | 职责 |
| --- | --- |
| [include/statekv/common/](include/statekv/common/) 与 [src/common/](src/common/) | 公共状态、类型、可注入时钟、CRC32 和文件描述符所有权 |
| [proto/](proto/) | V4 业务命令与对外 KV 协议 |
| [include/statekv/kv/](include/statekv/kv/) 与 [src/kv/](src/kv/) | V4 状态机、CAS 与写去重 |
| [include/statekv/service/](include/statekv/service/) 与 [src/service/](src/service/) | 有界请求队列、单 worker 顺序 apply 与关停 |
| [include/statekv/rpc/](include/statekv/rpc/) 与 [src/rpc/](src/rpc/) | brpc 入口校验、命令构造与响应映射 |
| [tests/unit/](tests/unit/) | 状态机与服务核心单元测试 |
| [tests/integration/](tests/integration/) | brpc 回环、并发 CAS、响应丢失与关停集成测试 |
| [tests/m0/](tests/m0/) | M0 依赖集成验收 |
| `docs/` | 本地设计、验收与排错记录，当前不入库 |

V4 的 `src/wal`、`src/raft`、`src/client`、`apps/` 与其余测试目录会在 M2–M4 逐步建立。

## 持续集成与发布

分支推送和 Pull Request 会运行 ASan/UBSan 与 TSan 配置的构建检查。推送 `v*` 标签且检查通过后，工作流会用 Release 预设构建并发布源码归档。由于 M0 及后续 V4 测试依赖本地第三方库前缀，CI 的测试步骤在依赖引导脚本入库后恢复。研发设计文档放在本地 `docs/`，由 Git 忽略规则和 CI 检查保护。

代码约束与开发流程见 [AGENTS.md](AGENTS.md)，工作流定义见 [GitHub Actions 配置](.github/workflows/ci.yml)。
