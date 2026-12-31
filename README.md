# StateKV

StateKV 是用 C++17 编写的强一致键值存储，在 Linux 上以固定三个投票节点运行。它提供单键读写、删除和按版本更新（CAS），适合保存会话归属等需要防止并发覆盖的状态。

例如，两台游戏服务器同时尝试接管同一个会话时，可以用同一份 `revision` 发起 CAS。只有先成功更新的一方能写入，另一方收到版本冲突后可以重新读取会话。

- **一致性**。读写都经过 Raft 日志。写入由多数派确认、Leader 在本地应用后，客户端才会收到成功响应。一个节点离线时，其余两个节点可组成多数派。失去多数派后，读写都无法完成。
- **重试**。状态机保存每个客户端最近一次已执行写请求的序号和结果。连接中断或 Leader 切换后，客户端可以用原请求重试。
- **恢复**。节点使用分段 WAL 保存 Raft 日志，通过 RocksDB Checkpoint 生成快照。落后副本可安装快照，再复制剩余日志。

## 构建

需要 Linux、C++17 编译器、CMake 3.21+、Ninja、pkg-config、Python 3.8+ 和系统 OpenSSL 开发库（≥ 1.1.1）。

先将以下依赖安装到同一前缀，默认为仓库下的 `third_party/install`。已验证的版本为 Protobuf 3.6.1（含 `protoc`）、brpc 1.18.0、NuRaft 3.0.0、RocksDB 10.6.2，默认构建还需要 GoogleTest。使用其他安装目录时，在配置命令末尾加上 `-DSTATEKV_DEPS=/绝对路径`。

```bash
cmake --preset release
cmake --build --preset release -j2
```

构建后，服务端和命令行客户端分别位于 `build/release/statekv-server` 和 `build/release/statekv-cli`。

## 在本机启动三节点

[示例配置](config/cluster.textproto) 使用回环地址，客户端端口为 7101–7103，Raft 端口为 8101–8103。各节点的数据目录为仓库下的 `data/n1`、`data/n2`、`data/n3`。`data_dir` 相对于配置文件所在目录解析。

首次启动使用三个空数据目录。在仓库根目录打开三个终端，每个终端运行一行，先启动节点 2 和 3，最后启动负责引导集群的节点 1。

```bash
./build/release/statekv-server --config config/cluster.textproto --node 2 --init
./build/release/statekv-server --config config/cluster.textproto --node 3 --init
./build/release/statekv-server --config config/cluster.textproto --node 1 --init
```

三个节点都输出 `ready` 后，在第四个终端运行下面的示例。客户端从指定节点发起请求，并根据 Leader 提示自动重定向。

### 创建、读取和更新会话

```bash
cli=./build/release/statekv-cli
cfg=config/cluster.textproto

# 预期版本为 0，只有键不存在时才能创建
"$cli" --config "$cfg" --node 2 --client-id demo --request-id 1 cas session:42 0 server-a
"$cli" --config "$cfg" --node 3 get session:42

# 无条件覆盖，再删除
"$cli" --config "$cfg" --node 2 --client-id demo --request-id 2 put session:42 server-b
"$cli" --config "$cfg" --node 1 --client-id demo --request-id 3 delete session:42
```

第一次读取应返回 `server-a` 和对应的 `revision`。要避免覆盖其他客户端的修改，可将上面的 `put session:42 server-b` 换成 `cas session:42 <revision> server-b`，把占位符替换为读取到的数字。版本取自成功修改时的 Raft 日志索引，不能假定连续递增。

### 请求约定

| 参数或状态 | 客户端行为 |
| --- | --- |
| Key 和 value | Key 长度为 1–256 字节，value 最大 64 KiB |
| `client_id` | 写入时必填，最长 128 字节。独立写入方使用不同 ID |
| `request_id` | 同一客户端串行写入，从 1 开始连续编号。CAS 冲突也消耗序号。Get 使用 0，CLI 自动设置 |
| 超时或断线 | 请求可能已经生效。保留原客户端 ID、请求序号和全部参数重试，确认结果后再发下一笔写入 |
| `BUSY` | 检查队列或客户端容量，避免立即密集重试 |
| `NOT_LEADER` | 可用 `--direct` 关闭 CLI 自动重定向，查看节点返回的 `leader_hint` |

服务端默认允许最多 1,024 条、合计 16 MiB 的在途编码命令，等待超时为 1,500 ms。CLI 的 `--timeout-ms` 控制单次 RPC 的等待时间。完整请求和响应定义见 [kv.proto](proto/kv.proto)。

## 停止与重启

在节点终端按 Ctrl+C 正常停止。**仅在创建新集群时使用 `--init`**。重启时使用原配置、节点编号和数据目录，例如：

```bash
./build/release/statekv-server --config config/cluster.textproto --node 2
```

每个节点独占自己的数据目录。启动时会核对节点身份、配置、日志和已应用进度。当前磁盘格式为 `state_db` v3 和 WAL v2。目录丢失、挂载异常或校验失败时，先隔离节点并保留现场，切勿重新初始化或单独替换存储文件。

## 数据如何持久化

[brpc 接口](src/rpc/) 校验请求并放入有界队列。[NuRaft 适配层](src/raft/) 提交命令，通过[分段 WAL](src/wal/) 持久化日志。提交后，[状态机](src/kv/) 按日志顺序执行命令，用同一个 RocksDB WriteBatch 同步写入业务数据、去重结果和应用进度。

### 快照与日志回收

节点每推进 10,000 条日志触发一次自动快照，计数包含读请求和配置项。快照发布后保留边界前最近 5,000 条日志。例如快照索引为 20,000 时，可回收到 15,000。同步创建和校验快照期间，本节点后续请求的应用会等待。

需要手动生成本地快照时，先停止目标节点，保持另外两个节点在线，再执行：

```bash
./build/release/statekv-server --config config/cluster.textproto --node 2 --checkpoint-only
```

命令退出后按原配置重启节点。离线发布只创建快照，同一索引重复发布会返回冲突。以 `snapshots/MANIFEST` 为准，快照可能与业务库共享 SST 硬链接，请勿原地修改文件。

### 自动快照

默认每推进约 10,000 条 Raft 日志创建一次快照，回收时保留快照边界前的 5,000 条日志。可以在节点启动时单独或组合使用以下参数。

- `--snapshot-distance 50000` 将触发间隔调到约 50,000 条。可用范围为 5,001 到 2,147,483,647。较大间隔会占用更多 WAL 空间，并增加重启校验和单次回收的工作量。
- `--async-snapshot` 让每个节点使用一个后台线程。应用线程仍在确定的索引创建 RocksDB Checkpoint，随后继续处理请求。后台校验文件、发布清单并准备 WAL 回收，最终切换仍在 NuRaft 回调内同步完成。一次只处理一份快照，关停时等待在途任务完成。若安装远端快照遇到正在发布的本地快照，Leader 需要重试。

两个参数都不影响离线快照。移除参数并重启即可恢复默认间隔和同步执行方式。

### 可选的 Leader 组提交

默认逐条同步追加。在各节点启动参数中加入 `--group-commit`，Leader 会合并已排队的请求，每批最多 32 条、256 KiB。同段共享一次同步，跨段逐段同步。该模式使用 NuRaft 单锁，慢刷盘可能影响心跳和选主。是否有吞吐收益取决于队列积压和磁盘延迟，建议先在目标环境压测。

### 可选的状态机批量应用

如果并发写入时已提交的日志在等待应用，可以让状态机一次同步写入多条命令。这个选项作用于日志提交之后，独立于 Leader 的 `--group-commit`。批内命令按日志顺序执行，整批持久化成功后才逐条返回结果。没有积压时立即处理单条命令。

此功能需要单独构建。将 NuRaft 3.0.0 源码放在 `third_party/NuRaft-3.0.0`，准备好 Boost.Asio、Boost.System、Ninja 和 `patch`。以下命令使用默认依赖目录，在源码副本上应用[扩展补丁](patches/nuraft-3.0.0-apply.patch)，保留原版安装。

```bash
bash patches/build_apply.sh
cmake --preset release -B build/apply -DSTATEKV_BATCH_APPLY=ON
cmake --build build/apply -j2
ctest --test-dir build/apply -R '^statekv_apply_' --no-tests=error --output-on-failure
```

用 `build/apply/statekv-server` 启动节点，并在原启动参数后加 `--apply-batch 8`。可选上限为 4、8、16 条。高并发下可对照 `--group-commit --apply-batch 8` 和 `--group-commit --apply-batch 16`。省略该参数或设为 `1` 即恢复逐条应用。批次不跨越配置项，自动快照在批末检查。建议先在目标环境[对比吞吐和尾延迟](tests/bench/compare.md#三节点批量应用对照)。

### 可选的 Follower 批量持久化

使用上面的隔离构建。已有旧版扩展的用户需要重新执行 `bash patches/build_apply.sh` 并重新构建服务端。启动节点时可加 `--follower-batch`，默认关闭。该开关仅在接收复制时生效，独立于 Leader 组提交与状态机批量应用。为便于换主，可在三个节点使用相同配置。

[复制扩展](patches/nuraft-3.0.0-follower.patch)只合并同一 AppendEntries 请求内连续新增的 2–32 条业务日志，载荷合计最多 256 KiB。单条、重叠、冲突覆盖、配置变更和超限请求沿用原路径。同一段内共享一次数据同步，跨段逐段同步，整批持久化后才能确认。写入失败会停止节点，需排查存储故障并按正常流程恢复。磁盘格式不变，移除参数重启可恢复原路径。

### 可选的 ReadIndex

隔离构建可加 `--read-index`，用于固定三投票节点集群，默认关闭。已有隔离构建需要先重跑 `bash patches/build_apply.sh` 再编译服务端。Leader 将已排队的 Get 分组，在本任期有已提交日志时，为每组通过 AppendEntries 取得一次新的多数派确认。等本地状态机追到安全索引后，再批量读取 RocksDB。Get 不追加 WAL，也不推进应用索引。

每条请求仍有独立超时。无多数派时读取失败，客户端可按原有规则重试。写请求仍走原有 Raft 路径。`--read-index` 可和组提交、批量 Apply 及 Follower 合批一起使用。移除参数并重启可恢复日志读，客户端协议和磁盘格式不变。

## 测试

以下命令使用独立临时目录启动测试集群，无需手动启动服务。

```bash
# 三节点读写、换主和重试
ctest --preset release -R three_node --no-tests=error --output-on-failure

# 全量回归
ctest --preset release --no-tests=error --output-on-failure
```

[存储测试](tests/storage/) 覆盖 WAL 损坏和同步失败，[集群测试](tests/cluster/) 覆盖快照追赶与重启，[历史检查](tests/history/) 核对并发单键操作。性能测试的构建选项、负载和统计口径见[压测指南](tests/bench/README.md)。
