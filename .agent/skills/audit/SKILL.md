---
name: audit
description: 对 StateKV 核心模块执行分布式一致性、崩溃恢复、并发安全与协议边界专项审计。当完成或大幅修改 raft、storage、kv、net、server 代码，或阶段验收前使用。
---

# StateKV 安全与一致性审计

目标：在代码合入前，逐条对照设计不变量查出“能编译通过但运行期破坏一致性/丢失数据”的隐蔽缺陷。

## 1. 审计范围与入口

先根据改动路径选定对应检查项（可多项并行）：
- `include/statekv/raft/`、`src/raft/` → 执行 **第 2 节**
- `include/statekv/storage/`、`src/storage/` → 执行 **第 3 节**
- `include/statekv/kv/`、`src/kv/` → 执行 **第 4 节**
- `proto/`、`src/net/`、`src/server/` → 执行 **第 5 节**

## 2. Raft 共识红线（src/raft）

1. **旧任期提交禁令**：Leader 推进 `commitIndex` 到 `N` 时，是否强制校验 `log.termAt(N) == currentTerm` 且多数派 `matchIndex >= N`？严禁直接按复制数提交旧任期条目。
2. **先持久化再响应**：
   - `RequestVote` 发起前与投赞成票前，是否先完成 `Storage::saveHardState()`？
   - `AppendEntries` 截断/追加日志后，是否先完成 `Storage::appendBatch()` 再返回 `success = true`？
   - 持久化失败时是否立即停止参与共识（不继续投票/确认）？
3. **心跳与日志匹配**：空 `entries` 的心跳是否同样校验 `prevLogIndex / prevLogTerm`？
4. **安全截断**：
   - 冲突截断是否绝不触碰 `index <= commitIndex`？（若出现则视为致命断言/报警）
   - 收到较短但无冲突的 `AppendEntries` 时，是否保留本地已有后缀而不误截断？
5. **乱序与过期消息防御**：收到更高 `term` 的请求或响应时是否立刻更新 `term`、清空 `votedFor`、降级并持久化？是否忽略低 `term` 或过期 `generation` 响应？
6. **逻辑索引封装**：是否杜绝裸 `entries_[global_index]` 访问，所有索引计算均正确处理 `lastIncludedIndex` 偏移？

## 3. 存储与崩溃一致性红线（src/storage）

1. **系统调用完整性**：`writeAll` 是否处理 `EINTR` 与 partial write？每次 `write`、`fdatasync`/`fsync`、`rename` 返回值是否全部检查？
2. **WAL 校验与恢复语义**：
   - CRC32 是否覆盖 `type + payload`？是否校验 `magic`、`format_version`、最大 record 长度？
   - 冲突截断与追加是否属于同一个逻辑批次记录？
   - 恢复时是否严格区分“尾部未完成记录截断 + fsync”与“中段 CRC 损坏直接报错停机”？
   - 恢复后 `commitIndex` 是否从快照 index 起步，绝不把 WAL 全部日志直接当已提交 apply？
3. **代际快照原子发布**：是否严格执行 `写 snapshot.N.tmp + fsync` → `写 wal.N.tmp + fsync` → `rename 正式文件 + 目录 fsync` → `写 manifest.tmp + fsync` → `rename manifest + 目录 fsync` → `删除旧代文件`？
4. **InstallSnapshot 安全**：是否拒绝倒退到比本地 `commitIndex/lastApplied` 更旧的快照？若本地在 `lastIncludedIndex` 处 term 匹配，是否保留后缀？

## 4. 状态机、去重与 TTL 红线（src/kv）

1. **确定性 apply**：`apply()` 内是否零本地时间调用、零随机数、零外部 I/O？
2. **CAS 与防 ABA**：CAS 是否在 apply 阶段判定？`revision` 是否使用全局 Raft Log Index（删后重建不复用）？CAS 冲突是否不修改 `revision`？
3. **去重表可靠性**：`ClientRecord` 是否随快照完整持久化？是否按 `lastRequestId` 严格区分重复（校验摘要）、过期、跳号？
4. **TTL 一致性（若已实现）**：是否仅由 Leader 定时器提案 `Expire(key, revision)`，并在状态机按版本号条件删除？Follower 或 Get 是否严禁按本地时钟自行删除？

## 5. 并发与网络背压红线（proto / net / server）

1. **单所有者边界**：网络线程是否零同步磁盘 I/O？跨线程是否只传不可变消息与 `conn_id + generation`（无裸连接指针）？
2. **防饥饿隔离**：客户端请求队列是否有上限且满时返回 `BUSY`？共识 RPC 与定时事件是否有独立通道，不被客户端流量饿死？
3. **分帧安全**：解帧是否先校验 `payload_length <= max_frame_bytes` 再分配缓冲区？
4. **ID 与枚举规范**：是否严格区分 `rpc_id`（连接级）与 `client_id/request_id`（业务级）？Proto 枚举 0 值是否为 `UNSPECIFIED`？

## 6. 审计输出格式

```text
## 审计结论：<PASS / FAIL（含 N 个阻塞项）>

| 检查项 | 状态 | 位置 | 说明 |
|---|---|---|---|
| Raft 旧任期提交禁令 | PASS | src/raft/raft_core.cpp:218 | 已校验 termAt(n) == current_term_ |
| WAL 中段损坏处理 | FAIL | src/storage/wal_storage.cpp:142 | 中段 CRC 错误被静默截断，须改为返回 Corruption |

### 必须修复（Blocker）
1. ...
### 建议优化（Suggestion）
1. ...
```
