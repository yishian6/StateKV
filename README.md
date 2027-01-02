# StateKV

StateKV 是用 C++17 编写的强一致键值存储，在 Linux 上以固定三个投票节点运行。它提供单键读写、删除和按版本更新（CAS），适合保存会话归属等需要防止并发覆盖的状态。

例如，两台游戏服务器同时尝试接管同一个会话时，可以用同一份 `revision` 发起 CAS。只有先成功更新的一方能写入，另一方收到版本冲突后可以重新读取会话。

- **一致性**。默认通过 ReadIndex 读取，写入经过 Raft 日志。写入由多数派确认、Leader 在本地应用后，客户端才会收到成功响应。一个节点离线时，其余两个节点可组成多数派。失去多数派后，读写都无法完成。
- **重试**。状态机保存每个客户端最近一次已执行写请求的序号和结果。连接中断或 Leader 切换后，客户端可以用原请求重试。
- **恢复**。节点使用分段 WAL 保存 Raft 日志，通过 RocksDB Checkpoint 生成快照。落后副本可安装快照，再复制剩余日志。

## 构建

需要 Linux、C++17 编译器、CMake 3.21+、Ninja、pkg-config、Python 3.8+ 和系统 OpenSSL 开发库（≥ 1.1.1）。

先将以下依赖安装到同一前缀，默认为仓库下的 `third_party/install`。已验证的版本为 Protobuf 3.6.1（含 `protoc`）、brpc 1.18.0、RocksDB 10.6.2，默认构建还需要 GoogleTest。使用其他安装目录时，在配置命令末尾加上 `-DSTATEKV_DEPS=/绝对路径`。

将 [NuRaft 3.0.0](https://github.com/eBay/NuRaft) 源码解压到 `third_party/NuRaft-3.0.0`，并安装 Bash、GNU patch、Boost.Asio 和 Boost.System。首次配置会校验补丁涉及的上游文件，在临时副本上应用[扩展补丁](patches/)，用两个编译任务构建 NuRaft。依赖前缀需可写，扩展安装在独立子目录，原版安装保持不变。后续配置会复用相同源码、补丁和编译器的构建结果。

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

在节点终端按 Ctrl+C 正常停止。**仅在创建新集群时使用 `--init`**。重启时使用原配置、节点编号和数据目录。以下示例重启节点 2。

```bash
./build/release/statekv-server --config config/cluster.textproto --node 2
```

每个节点独占自己的数据目录。启动时会核对节点身份、配置、日志和已应用进度。当前磁盘格式为 `state_db` v3 和 WAL v2。目录丢失、挂载异常或校验失败时，先隔离节点并保留现场，切勿重新初始化或单独替换存储文件。

## 数据如何持久化

[brpc 接口](src/rpc/) 校验请求并放入有界队列。[NuRaft 适配层](src/raft/) 提交命令，通过[分段 WAL](src/wal/) 持久化日志。提交后，[状态机](src/kv/) 按日志顺序执行命令，用同一个 RocksDB WriteBatch 同步写入业务数据、去重结果和应用进度。

### 默认读写策略

三台节点使用相同配置，按上面的命令启动即可。下表列出默认构建的行为。

| 功能 | 默认行为 |
| --- | --- |
| Leader 组提交 | 合并已排队的写入，每批最多 32 条、256 KiB。同段共享一次同步，跨段逐段同步。使用 NuRaft 单锁，慢刷盘可能影响心跳。 |
| Follower 合批 | Leader 单次最多复制 32 条，Follower 合并同一请求中连续新增的 2–32 条业务日志，合计最多 256 KiB。持久化完成后才确认。冲突覆盖、配置变更和超限请求按原路径处理。 |
| 批量应用 | 每批最多 8 条已提交业务日志，无需等待凑批。按顺序执行，整批同步持久化后返回结果。批次不跨越配置项。 |
| ReadIndex | Leader 在本任期有已提交日志后，为一组 Get 获取新的多数派确认，等待本地应用到安全索引后读取。Get 不追加日志，每条请求独立超时。 |

### 快照与日志回收

默认每推进约 10,000 条 Raft 日志触发一次快照。写命令和配置项占用日志索引，ReadIndex 读取不占用。快照覆盖的最后 5,000 条日志会保留给落后副本。例如快照索引为 20,000 时，最多回收到 15,000。

每个节点同时只处理一个自动快照。应用线程创建 RocksDB Checkpoint 时会暂停后续应用。后台线程校验新旧快照、发布清单并准备日志回收。单段 WAL 可在后台预写保留日志，切换时补齐新增记录。跨段或日志代变化时回退到完整重写。关停会等待在途任务完成。

安装快照后，活动数据库位于 `snapshots/gen-*/work`。下一次远端安装持久化完成、旧代发送结束后，节点才会回收带有效归属清单的旧工作库。旧版本遗留的无标记目录会保留，请勿手工删除正在使用的目录。

每次在线安装成功会记录 `raft_install`。正常关停时，启用合批的节点会输出 `raft_follower`，包括交给合批接口的最大条数、成功批次和条数，以及因条数、字节、条目类型或索引不连续而回退的次数。

需要手动生成本地快照时，先停止目标节点，保持另外两个节点在线，再执行：

```bash
./build/release/statekv-server --config config/cluster.textproto --node 2 --checkpoint-only
```

命令退出后按原配置重启节点。离线发布只创建快照，同一索引重复发布会返回冲突。以 `snapshots/MANIFEST` 为准，快照可能与业务库共享 SST 硬链接，请勿原地修改文件。

## 调整参数和回退

- `--apply-batch N` 可选 1、4、8、16，设为 1 时逐条应用。
- `--snapshot-distance N` 允许 5,001 到 2,147,483,647。间隔越大，通常需要保留更多 WAL，单次回收工作量也会增加。该参数不影响离线快照。
- 如需回退，请在程序名后第一个参数位置加 `--baseline`，恢复逐条写入、日志读和同步快照。随后可按需添加 `--group-commit`、`--apply-batch 8`、`--follower-batch`、`--read-index` 或 `--async-snapshot`。切换配置无需重新初始化数据目录。

```bash
./build/release/statekv-server --baseline --config config/cluster.textproto --node 1
```

如需链接已安装在依赖前缀中的原版 NuRaft 3.0.0，使用独立目录执行 `cmake --preset release -B build/vanilla -DSTATEKV_BATCH_APPLY=OFF` 和 `cmake --build build/vanilla -j2`。此构建默认使用基线配置，不支持批量应用、Follower 合批和 ReadIndex。

## 测试

只验证状态机、Raft、WAL 和快照恢复时，可使用 `core` 预设。它需要上面的核心依赖和 GoogleTest，跳过 brpc、服务端、客户端和三节点 RPC 测试。构建目录为 `build/core`，与完整构建隔离。

```bash
cmake --preset core
cmake --build --preset core
ctest --preset core
```

完成 `release` 构建后，以下命令使用独立临时目录启动测试集群，无需手动启动服务。

```bash
# 三节点读写、换主和重试
ctest --preset release -R three_node --no-tests=error --output-on-failure

# 全量回归
ctest --preset release --no-tests=error --output-on-failure
```

[存储测试](tests/storage/) 覆盖 WAL 损坏和同步失败，[集群测试](tests/cluster/) 覆盖快照追赶与重启，[历史检查](tests/history/) 核对并发单键操作。性能测试的构建选项、负载和统计口径见[压测指南](tests/bench/README.md)。
