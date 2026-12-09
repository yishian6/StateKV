# StateKV 开发约束（AGENTS.md）

> 参考文档：`StateKV：基于 Raft 的分布式状态存储服务.md`、`StateKV_开发设计文档_v1.0.md`
> 唯一设计事实来源：`docs/design.md`  
> 架构与目录边界：`docs/architecture.md`  
> 阶段与验收门槛：`docs/roadmap.md`

## 1. 项目定位与冻结范围

StateKV 是面向 Linux / C++17 的固定三节点内存型强一致 KV 服务。  
核心主线：**网络请求 → Raft 提案 → 持久化与多数派复制 → 状态机应用 → 客户端响应**。

**明确禁止引入（严格冻结）**：
- LSM-Tree、分片、Multi-Raft、动态成员变更（Joint Consensus / ConfChange）
- 分布式事务、自研协程、通用 RPC 框架、TLS/认证体系
- 初期禁止从零手写 epoll Reactor（网络层先用 Muduo 或 Boost.Asio 跑通主线）

## 2. 不可违反的架构红线

1. **单所有者并发模型（Single-Owner）**
   - `RaftCore`、`RaftLog`、`KVStateMachine`、Pending 表归单个 Raft 逻辑线程独占。
   - **禁止**在 Raft 核心与状态机中随手加 `std::mutex`。
   - 网络 I/O 线程禁止同步刷盘或阻塞等待提交；跨线程只传值对象或不可变消息，禁止传递裸连接指针（须用 `conn_id + generation` 或 `weak_ptr`）。
   - 客户端请求队列与共识 RPC / 定时器通道必须容量隔离，禁止客户端洪峰饿死心跳与选举。
2. **模块依赖单向隔离**
   - `statekv_raft` 与 `statekv_kv` **严禁** `#include` 任何网络库头文件或真实 POSIX 文件/Socket API。
   - 所有时钟、网络传输、存储操作在 Raft 层必须通过抽象接口（`Clock` / `Transport` / `Storage`）注入，保证确定性模拟可运行。
3. **共识与持久化铁律**
   - 严禁仅凭多数派复制数量直接提交**旧任期**日志，只能提交当前任期日志以间接提交旧日志。
   - 投票（`currentTerm` / `votedFor`）和日志追加/截断**必须先 `fdatasync` 持久化**，完成后才允许发出 RPC 或回复成功。
   - 禁止通过裸 `vector` 下标访问全局日志索引，必须经 `RaftLog` 逻辑索引接口（兼容快照偏移）。
   - 状态机 `apply()` 必须严格确定性：禁止读取本地墙钟、生成随机数或执行外部副作用。
   - WAL 恢复区分“明确的未完成尾部截断”与“中段 CRC 损坏直接拒启”；严禁静默丢弃可能已提交的数据。

## 3. 代码、构建与提交规范

- **开发分支**：后续日常开发在 `dev_zjh` 进行，向 `main` 合入前先完成对应验证。
- 标准：C++17，开启 `-Wall -Wextra -Wpedantic`，新增代码要求**零编译警告**。
- 资源管理：统一 RAII（文件描述符使用 `UniqueFd`），禁止裸 `new/delete`。
- 错误处理：所有 `write`/`fsync`/`rename`/Storage/Codec 返回值必须显式检查，不得静默忽略。
- 协议规范：Proto 枚举 `0` 值一律定义为 `*_UNSPECIFIED`；严格区分连接级 `rpc_id` 与业务去重 `client_id/request_id`。
- **提交节制**：严禁每次零散小改就自动 `git commit`；仅在完成可独立验收的功能单元，或由人明确指示时，才按 `pr` skill 发起提交并先经人确认。
- **提交语言**：保留 `feat(raft)` 等类型与范围前缀，标题说明和正文使用中文。

## 4. 必须通过的构建与验证命令

每次修改代码后，在汇报完成前必须运行对应验证并贴出结果：

```bash
# 1) 默认开发与单元测试（ASan + UBSan）
cmake --preset debug-asan
cmake --build --preset debug-asan -j
ctest --preset debug-asan --output-on-failure

# 2) 涉及 net/ 或 server/ 多线程改动时必跑（TSan）
cmake --preset debug-tsan
cmake --build --preset debug-tsan -j
ctest --preset debug-tsan --output-on-failure
```

## 5. 工作流与 Skills 路由

开发按生命周期闭环推进：`plan（定契约） → 编码与测试 → bug（排错） → audit / review（把关） → pr（达里程碑或人工拍板后提交） → bench（P6压测）`。

| 阶段/场景 | 对应 Skill | 路径 |
|---|---|---|
| 开启新阶段/功能前定接口与测试矩阵 | `plan` | `.agent/skills/plan/SKILL.md` |
| 核心模块一致性/崩溃安全/并发体检 | `audit` | `.agent/skills/audit/SKILL.md` |
| 单测/模拟失败、Sanitizer 报错排错 | `bug` | `.agent/skills/bug/SKILL.md` |
| 提交前代码质量与架构边界评审 | `review` | `.agent/skills/review/SKILL.md` |
| 补充 C/C++ 接口契约与关键流程注释 | `comment` | `.agent/skills/comment/SKILL.md` |
| 完成功能单元或人工拍板后整理 Commit/PR | `pr` | `.agent/skills/pr/SKILL.md` |
| P6 基准压测、`perf/strace` 剖析与优化对照 | `bench` | `.agent/skills/bench/SKILL.md` |
