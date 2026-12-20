# StateKV 开发约束（AGENTS.md）

> 现行路线：**V4**（NuRaft + brpc + RocksDB + 自研分段 WAL）。旧原生 Raft 实现已归档到 `native-raft` 分支，不再作为开发基线。
> 本地设计细节：`docs/StateKV-v4.0.md`（M0–M5 里程碑、读写语义、故障矩阵）。
> 本地验证记录：`docs/recovery.md`（第三方库契约）、`docs/M0-preflight.md`（迁移顺序）、`docs/buglog.md`。
> `docs/` 当前不入库。仓库内对 agent 生效的约束以本文件为准；设计与实现细节以本地 V4 设计文档为准，两者冲突时先修正本文件再写代码。

## 1. 项目定位与冻结范围

StateKV 是面向 Linux / **C++17** 的固定三节点强一致 KV 服务。V4 第一版保存游戏会话，支持单键 Get、Put、Delete、CAS、日志读、重定向、写去重、分段 WAL 和快照恢复。
核心主线：**网络请求 → Raft 提案 → 持久化与多数派复制 → 状态机应用 → 客户端响应**。

锁定依赖（本机已验证组合：GCC 9.4、Protobuf 3.6.1）：

| 依赖 | 版本 | 用途 |
|---|---|---|
| NuRaft | 3.0.0 | 共识与复制 |
| brpc | 1.18.0 | 对外 RPC |
| RocksDB | 10.6.2 | `state_db` 与 `raft_meta` |
| Protobuf | 3.6.1 | 命令、协议、日志条目编码 |
| OpenSSL | 系统库 ≥ 1.1.1（本机 1.1.1f） | 去重摘要 SHA-256（不参与本地前缀校验的例外） |
| 自研分段 WAL | — | NuRaft 的日志存储后端 |

**首版明确禁止**：
- 用 RocksDB 或其他现成 KV/存储替换 Raft 日志存储；V4 禁止读写旧实现的数据目录或混合旧 WAL。
- 自研第二套共识/复制协议，或绕开 NuRaft 自行判定提交。
- Multi-Raft、分片、动态成员变更（Joint Consensus / ConfChange）、分布式事务。
- TTL、多条读策略开关、Lease Read、自适应批处理、动态背压、通用 SDK 平台、监控平台、通用测试平台（首版仅日志读；优化在 M5/P1 单独验证）。
- 自研协程、TLS/认证体系。
- 在现有代码中引入无所有权约束的互斥锁来"让多线程能跑"。

## 2. 不可违反的架构红线

### 2.1 持久化与确认顺序

1. 投票（`currentTerm`/`votedFor`）、日志追加/截断、配置变更**必须先 `fdatasync` 持久化**，完成后才允许发 RPC 或回复成功。
2. `raft_wal` 是 Raft 日志的唯一持久化来源；`raft_meta` 保存节点身份、任期、投票、配置和安装意图。业务快照/Checkpoint 不得覆盖节点身份与投票状态。
3. NuRaft 的 `end_of_append_batch` 返回 `void`：同步失败不能继续运行并返回成功，必须立即置 fatal、停止接入与确认（fail-stop），覆盖配置、截断、批量追加等路径。`parallel_log_appending_` 首版保持关闭；未验证前不得启用异步持久化。
4. 单节点内存日志示例只证明 API 行为，**不能**作为跟随者落盘或多数派确认的证据。
5. WAL 恢复：仅"可证明未确认的尾部短写"允许截断并同步；完整记录 CRC 错、内部缺口、封口段缺失必须拒启。MANIFEST 是权威索引来源，禁止按文件名最大值选尾段；严禁静默丢弃可能已提交的数据。
6. 新段/新清单发布：先同步新文件与目录，再同步 MANIFEST.tmp 并原子 rename、fsync 父目录，之后才使用新段；崩溃后只能得到完整旧代或新代。
7. 快照安装必须先持久化安装意图，不得直接覆盖运行中的 DB；无法证明一致的节点隔离后从健康副本重建，禁止按空节点重建身份。

### 2.2 状态机与去重确定性

- `apply()` 严格确定性：禁止读本地墙钟、生成随机数、调用外部服务或产生其他副作用。CAS 成败只在 apply 阶段判断，网络层不得预判。
- `revision` 取成功修改时的 Raft 日志索引；删除后重建也不复用旧版本。Put 覆盖、Delete 仅对存在的 Key 生效并返回 NotFound（无状态修改）、CAS 的 0 表示"仅当不存在"。
- 外部写按 `client_id/request_id` 在 apply 中去重：同 ID 同摘要返回缓存结果；同 ID 不同摘要返回 `Invalid`；ID 小于 `lastRequestId` 返回 `Stale`；等于 `lastRequestId+1` 才执行并记录结果（包括 CAS 冲突）；跳号拒绝。
- CAS 冲突返回当前业务 revision（键不存在时为 0）；新 client 超过 `max_clients` 时返回 `Busy` 且不注册。去重只记录真正执行过的请求。
- 业务数据、去重记录、`applied_index`（progress）必须在**同一个 RocksDB WriteBatch 中同步写入**；重复项、冲突和只读命令也要推进进度。
- 去重记录必须随快照持久化并随状态机恢复，禁止只存 Leader 内存或按 LRU 随意淘汰。
- `state_db` 内部记录带格式版本（当前为 3，元数据绑定集群与节点身份及已应用日志前缀摘要，去重摘要为规范化命令的 SHA-256）；旧格式拒绝打开，不做静默迁移。格式变更必须升版本并补充旧格式拒启测试；需要保留业务状态时从完整命令序列重建并核对。
- Get 不占写请求序号、不进入去重表；首版 Get 走 Raft 日志读。协议上 Read 只接受 GET 且 `request_id` 固定为 0；Mutate 只接受 PUT/DELETE/CAS，要求 `client_id` 非空且 `request_id` 从 1 开始。
- 入口确定性限制：Key 1–256 字节、value 不超过 64 KiB、`client_id` 不超过 128 字节；非法请求同步返回 `INVALID`，不得入日志、不得占用日志索引。队列满返回 `BUSY`。
- 客户端响应前必须已完成本地状态机应用；提案入队、库受理、写入成功、业务成功是四个不同事件，不得混同。

### 2.3 线程、回调与请求生命周期

1. 禁止在 brpc 的 IO/bthread 线程上同步刷盘、等待提案提交或做慢查询；校验后复制请求到有界队列，队列满返回 BUSY。
2. 客户端请求队列与 NuRaft 复制/心跳通道必须容量隔离，禁止客户端洪峰饿死心跳与选举。
3. NuRaft 异步提交的返回值只代表受理：`get_accepted()` 成功不是业务成功。完成对象必须在注册回调前准备好；禁止持锁注册、禁止同一请求被完成两次。
4. 每个请求用唯一的完成权（原子 CAS/一次性状态）选出唯一赢家；输家只清理内部资源，不得读写 response、controller、done；调用 done 后不得再引用 RPC 对象；禁止跨回调捕获裸 request/connection。
5. 服务端超时只结束等待，已进入 Raft 的命令仍可能成功。业务 ID 与每次调用的 attempt ID 分开；迟到事件不得完成另一笔 RPC。提案配额只能在拒绝或最终处理时释放。
6. 不得假设 NuRaft 回调固定在某个线程：同步完成、提交线程、注册线程都可能触发完成路径，必须都安全。
7. 库回调中禁止反向持业务锁等待业务线程；禁止在 NuRaft 网络线程中做慢查询或等待下一条日志。新增模块必须有明确的单一所有者，跨线程只传值对象或带所有权的完成对象。
8. 关闭顺序固定：**停止接入 → 完成/终止所有 Pending 等待者 → 停止 NuRaft → 等待所有回调退出 → 关闭 RocksDB 与 IO 执行器**。未完成请求的完成对象必须持续到其回调不再可能执行。
9. `KVService` 遇到任一内部 apply 错误必须 fail-stop：先关闭接入并拒绝排队请求，在锁外完成当前与等待回调，再退出 worker；不得继续应用后续命令或复用原日志索引。通过 `hasFatalError()` 暴露不可恢复状态（正常 `stop()` 不算失败）；后续 RaftAdapter 必须据此停止接入与提案。

### 2.4 模块边界

- V4 新代码按 `src/rpc`、`src/wal`、`src/raft`、`src/kv`、`src/service`、`src/client`、`apps`、`tests/{unit,storage,cluster,history}` 组织；实际落地时可微调，但边界不得突破。
- `src/kv`、`src/wal` 不得包含 brpc/NuRaft 头文件，也不得直接使用 socket；只通过 `src/raft`/`src/service` 的适配层接入。NuRaft 相关代码集中在 `src/raft`。
- 日志条目编码必须使用锁定 NuRaft 版本的 `pack/apply_pack` 语义，禁止自造不兼容格式；解码前校验长度、数量、连续性与上限，禁止加法溢出或直接按未校验长度分配。
- 旧原生实现（`src/net`、`src/server`、`src/storage`、`src/raft`、`src/kv`、旧协议与旧测试）已从 `dev_zjh` 移除，仅保留在 `native-raft` 分支；不得从该分支恢复旧协议、旧存储格式或旧数据目录。`include/statekv/common` 与 `src/common` 是保留的通用工具，可按需复用或替换。
- 禁止将第三方依赖的示例源码（如 NuRaft `examples/`）编译进生产库；示例只允许出现在 M0/验证测试中，并在验收后隔离。
- 集群成员由 `config/cluster.textproto` 描述：固定三个投票成员，节点编号、地址、客户端端口、Raft 端口、数据目录和 `bootstrap_node_id` 均可配置；运行期成员变更仍然冻结。只有引导节点在启动引导阶段逐个加入其余成员，禁止提供运行期加删节点入口。
- M2 使用内存日志存储与内存状态管理，不支持进程重启恢复；服务端必须拒绝在非空 `state_db` 上启动。该限制在 M3 接入自研 WAL 后移除，不得把 M2 进程存活期间的测试结论当作崩溃恢复证明。
- 一个节点只有在本地配置包含全部三个正常（非 new joiner）成员后才开放 brpc 业务端口；请求前必须检查本节点是否 Leader，非 Leader 返回 `NOT_LEADER` 和能确定的 `leader_hint`（选举/丢失领导期间允许为 0，由客户端重新路由）。

## 3. 代码、构建与提交规范

- **开发分支**：日常开发在 `dev_zjh`；`main` 仅在对应阶段验证完成后更新。`native-raft` 仅作归档参考，不从其回合并新代码。
- 标准：C++17，开启 `-Wall -Wextra -Wpedantic`，新增代码**零编译警告**（第三方源码警告需按目标隔离，不得对自有代码降级）。
- 资源管理：统一 RAII（文件描述符使用 `UniqueFd`），禁止裸 `new/delete`。
- 错误处理：所有 `write`/`fsync`/`fdatasync`/`rename`/Storage/Codec/RocksDB 返回值必须显式检查，不得静默忽略。
- 协议规范：Proto 枚举 0 值一律定义为 `*_UNSPECIFIED`；使用新包名 `statekv.v4`，保留已废弃字段号（如 TTL 的 7），不得复用；严格区分连接级 `rpc_id` 与业务去重 `client_id/request_id`。
- 依赖管理：第三方依赖安装在本地前缀 `third_party/install`（`STATEKV_DEPS` 可覆盖），不得直接依赖系统安装的同名库；升级或替换锁定版本前，先重跑 M0 并更新 `docs/recovery.md`。NuRaft 二进制版本以安装来源与示例目录记录，引入版本校验前不得声称 CMake 已验证其版本。OpenSSL Crypto 是例外：使用系统库并要求 ≥ 1.1.1，不复制进 `third_party/install`；升级时需重跑 M1 测试并更新 `docs/recovery.md`。
- **提交节制**：严禁每次零散小改就自动 `git commit`；仅在完成可独立验收的功能单元，或由人明确指示时，才按 `pr` skill 发起提交并先经人确认。
- **提交语言**：保留 `feat(raft)` 等类型与范围前缀，标题说明和正文使用中文。

## 4. 必须通过的构建与验证

修改代码后，在汇报完成前必须运行对应验证并贴出结果：

```bash
# 1) 默认开发与单元测试（ASan + UBSan，含 M0 需额外开启）
cmake --preset debug-asan
cmake --build --preset debug-asan -j2
ctest --preset debug-asan --output-on-failure

# 2) 涉及 net/、server/、回调、NuRaft/brpc 线程或共享状态改动时必跑（TSan）
cmake --preset debug-tsan
cmake --build --preset debug-tsan -j2
ctest --preset debug-tsan --output-on-failure

# 3) 涉及第三方依赖使用方式或 M0 代码改动时（Release，M0 默认关闭）
cmake --preset release -DSTATEKV_BUILD_M0=ON
cmake --build --preset release --target statekv_m0 statekv_m0_raft -j2
ctest --test-dir build/release -R 'statekv_m0' -V
```

- 默认构建开启 V4（`STATEKV_BUILD_V4=ON`），需要本地 `third_party/install` 中的 Protobuf、RocksDB 10.6.2、brpc 1.18.0、NuRaft 3.0.0 和 GoogleTest；CI 当前用 `-DSTATEKV_BUILD_V4=OFF` 只做基础构建。
- **brpc 集成测试与三节点集群测试不在 TSan 构建中编译**：brpc 未做 TSan 插桩，全局 worker/Timer 线程与 protobuf 对象的生命周期交接会产生与真实缺陷无法区分的报告，扩大抑制会覆盖自有代码。自有线程模块（KVService、状态机）的 TSan 覆盖在 `tests/unit`；brpc 入口在 ASan/UBSan 与 Release 下验证。新增自有线程逻辑必须补能进 TSan 的单元测试。
- 本机系统 `ctest` 3.16 不支持 `--preset`，会**静默报告 0 个测试**；必须使用仓库内 `.tools/bin/ctest`（`PYTHONPATH=.tools`）。CI/新环境应使用 CMake ≥ 3.20 的 `ctest`。
- 构建预设默认 `jobs: 2`（本机内存限制）；CI 的 `--parallel` 与本地一致性问题在调整前不要忽略。
- brpc TSan 抑制只允许限定到未插桩的 `libm0_brpc.so`，不得扩大到 StateKV 自己的服务、回调或生成代码；不得据此声称 brpc 内部无竞态。
- M0 测试不覆盖真实故障与掉电；进入 M1 后，每次修改状态机/去重语义必须补充 §6.3 手算序列与重启核对。

## 5. 阶段门槛

按 `docs/StateKV-v4.0.md` §8 的 M0–M5 顺序推进，进入下一阶段前上一阶段验收必须通过并留下可复现命令与结果。

- **M0 构建（已完成）**：四个依赖共同链接、启动、退出；记录 ACK/回调/刷盘契约。
- **M1 状态机与 brpc 入口（已完成，单进程直接 apply）**：§6.3 序列、重启恢复、去重、容量、批写入失败均有单元测试；brpc 回环覆盖校验、重试、并发 CAS、响应丢失后重试和关停排空。独立进程入口已在 M2 提供；服务端超时与 Pending 表由 M2 的 ProposalQueue 管理。
- **M2 三节点（内存日志）**：配置驱动的三节点引导、NuRaft 提案与状态机应用、Leader 路由与 `leader_hint`、日志读、并发 CAS、杀主后的换主与重试去重已由三进程测试覆盖。已覆盖截断实际回包后换主重试、少数派拒绝读写及非空目录拒启。内存日志不支持重启恢复，WAL 持久化、快照与整群重启留到 M3/M4。
- **M3 磁盘（已通过验收）**：`src/wal` 的分段 WAL 核心（MANIFEST、段/记录 CRC32C、滚动、`writeAt`/`compact` 新代发布、尾部截断与损坏拒启）已独立实现并通过 `tests/storage`；已接入 `DiskLogStore` 和持久 `raft_meta`，重启必须校验 `state_db` 身份及已应用前缀。 三节点小段滚动、短尾恢复、跨段冲突、跟随者追赶与节点故障注入见 `tests/cluster/recovery_test.py`。
- M4 交付（快照安装与整群重启）、M5 可选优化。

未通过门槛不得开始下一阶段；不得用内存示例结果替代真实持久化/集群结论。

## 6. 工作流与 Skills 路由

开发按生命周期闭环推进：`plan（定契约） → 编码与测试 → bug（排错） → audit / review（把关） → pr（达里程碑或人工拍板后提交） → bench（M5/P1 压测）`。

| 阶段/场景 | 对应 Skill | 路径 |
|---|---|---|
| 开启新阶段/功能前定接口与测试矩阵 | `plan` | `.agent/skills/plan/SKILL.md` |
| 核心模块一致性/崩溃安全/并发体检 | `audit` | `.agent/skills/audit/SKILL.md` |
| 单测/模拟失败、Sanitizer 报错排错 | `bug` | `.agent/skills/bug/SKILL.md` |
| 提交前代码质量与架构边界评审 | `review` | `.agent/skills/review/SKILL.md` |
| 补充 C/C++ 接口契约与关键流程注释 | `comment` | `.agent/skills/comment/SKILL.md` |
| 完成功能单元或人工拍板后整理 Commit/PR | `pr` | `.agent/skills/pr/SKILL.md` |
| M5/P1 基准压测、`perf/strace` 剖析与优化对照 | `bench` | `.agent/skills/bench/SKILL.md` |
