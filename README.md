# StateKV

StateKV 是一个面向 Linux 的 C++17 分布式键值存储项目，目标是在固定三节点上用 Raft 提供强一致的读写和 CAS。日常开发在 `dev_zjh` 分支进行。

当前开发路线为 **V4**：NuRaft + brpc + RocksDB + 自研分段 WAL。旧的原生 Raft 实现已从 `dev_zjh` 移除，完整代码保留在 `native-raft` 分支作为归档，不再作为开发基线。

## 当前进度

- **M0 依赖集成验证已完成**：NuRaft、brpc、RocksDB 和 Protobuf 能在同一构建中链接、启动、退出，并记录了异步提交、回调线程、刷盘钩子和快照的接口契约。
- **M1 状态机与 brpc 入口已完成（单进程直接 apply）**：命令编码、CAS 语义、写去重、client 容量、同批持久化，以及 Read/Mutate 校验、有界队列、唯一完成权、响应丢失重试、并发 CAS 和关停排空均已实现。单元测试位于 `tests/unit/`，brpc 集成测试位于 `tests/integration/`。设计细节见本地 `docs/StateKV-v4.0.md`。
- **M2 三节点（内存日志）**：集群成员由配置文件描述，固定三个投票节点；引导节点启动后逐个加入其余节点，三成员就绪后才开放 brpc 业务端口。已接通 NuRaft 提案、状态机应用、Leader 路由、日志读、并发 CAS 与杀主后的重试去重。三进程集群测试位于 `tests/cluster/`。M2 使用内存日志/状态管理，进程重启恢复留待 M3 的 WAL。
- **M3 磁盘（已通过验收）**：自研分段 WAL 核心已独立完成，包含 MANIFEST、段文件、CRC32C、滚动、冲突/压缩新代发布、尾部截断恢复与损坏拒启；`tests/storage/segmented_wal_test.cpp` 已覆盖。WAL v2 使用 36 字节记录头，恢复时先校验头部 CRC32C 和索引，拒绝打开 v1 格式。NuRaft 已接入 `DiskLogStore`，整批替换使用一次清单发布。独立 RocksDB `raft_meta` 同步保存节点身份、任期投票和配置。
- **M4 功能交付与原版基线采集完成**。状态机支持在当前已应用索引生成本地 RocksDB Checkpoint，创建后只读校验 SST 校验和及 v3 元数据。该接口由状态机所有者串行调用，校验期间会暂停应用。服务端已接入 NuRaft 在线快照接收、安装和中断恢复。自动快照和常规日志回收已开启。三进程整群重启与单键历史检查见 M4.5。修复版完成了单轮写入复测，完整矩阵仍待复验。
- **M5 性能优化进行中**。独立 WAL 组提交、换代合并写和分块读取已实现。WAL 索引读取已与刷盘解耦。服务端默认逐条同步，可通过 `--group-commit` 启用 Leader 批量提案和共享刷盘。

## M1 运行约定

- Key 限 1–256 字节，value 最大 64 KiB，client_id 最大 128 字节。写请求必须带非空 client_id，写序号从 1 开始。读请求序号固定为 0。
- 队列满返回 `BUSY`。发生内部存储或命令错误后，服务关闭接入，排队请求与新请求返回 `UNAVAILABLE`。业务冲突、重复请求和未找到键仍正常推进应用进度。
- 业务去重按规范化命令的 SHA-256 判断同一请求。恢复另行核对已应用日志前缀，磁盘兼容性见下文。

## 启动本机三节点（M3）

节点列表、节点编号、地址、客户端/Raft 端口和各自数据目录都来自 [config/cluster.textproto](config/cluster.textproto)。首版仍固定三个投票成员，运行期不做成员变更；`bootstrap_node_id` 指定唯一负责加入其他节点的引导节点。`data_dir` 相对配置文件所在目录解析。

仅新集群首次启动时为每个节点加 `--init`。重启时必须去掉该参数。若数据目录丢失或挂载异常，请先隔离节点并恢复存储，切勿用 `--init` 重建身份。先启动非引导节点，再启动引导节点（引导节点需要其余节点已在监听）：

```bash
./build/debug-asan/statekv-server --config config/cluster.textproto --node 2 --init
./build/debug-asan/statekv-server --config config/cluster.textproto --node 3 --init
./build/debug-asan/statekv-server --config config/cluster.textproto --node 1 --init
```

三成员配置一致后各节点才打开客户端端口。命令行按 `leader_hint` 自动换节点路由：

```bash
cli=./build/debug-asan/statekv-cli
"$cli" --config config/cluster.textproto --node 2 --client-id demo --request-id 1 put demo first
"$cli" --config config/cluster.textproto --node 3 get demo
"$cli" --config config/cluster.textproto --node 1 --direct get demo   # 非 Leader 可观察 NOT_LEADER 与 leader_hint
```

写操作必须显式提供 `--client-id` 和正整数 `--request-id`。同一个客户端一次只发一笔写，从 1 开始连续编号。超时或断线后保留原身份、序号和参数重试。CAS 冲突会消耗写序号。GET 不消耗写序号。

三节点服务默认将排队及等待 NuRaft 最终结果的请求合计限制在 1024 条、16 MiB 编码命令内。容量不足返回 `BUSY`。服务端从入队起计时，默认 1500 ms 到期。排队超时会撤销命令，已提案超时只结束 RPC 等待，操作仍可能生效。CLI 的 `--timeout-ms` 则控制单次客户端调用。

集群验收会在临时目录启动三个进程，使用测试代理截断一次 CAS 回包，终止 Leader 后验证新主上的值和原版本，再终止一个节点检查少数派读写。可用 `ctest --preset release -R three_node -V` 复跑。

### 可选的 Leader 组提交

在每个节点的启动命令后加 `--group-commit`，换主后新 Leader 也会使用该模式。移除参数并逐节点重启即可恢复默认路径，数据格式不变。重启已有节点时不要加 `--init`。

- 提案线程只合并已经排队的连续命令，不等凑批。每批最多 32 条，编码载荷合计最多 256 KiB。单条和超出批量上限的合法单条命令走常规追加。
- Leader 同段共用一次数据同步，跨段逐段同步。首批实际合并后日志会出现 `wal_group_commit first_batch_records=N`。仍须经 NuRaft 提交和本地应用才返回成功。Follower 仍逐条同步。
- 默认路径读取已发布的日志起点、尾部和任期时不等待追加刷盘。组提交模式为避免配置日志插入批内，使用 NuRaft 单锁，慢刷盘仍可能阻塞心跳并触发换主。建议先在目标磁盘上对照验证再启用。

可用 `ctest --preset release -R 'three_node_group_commit|recovery_.*_slow|recovery_group_' --no-tests=error --output-on-failure` 复验。三节点测试使用实际服务端，故障注入使用隔离测试节点。

**磁盘兼容性**　当前使用 `state_db` v3 和 WAL v2。旧版业务库缺少来源与已应用前缀证明，启动时拒绝打开，不自动升级。保留旧目录，需要恢复时从完整且可信的命令序列重建并核对，不能仅替换单个目录。

首次引导使用空的节点目录。已完成三节点引导的节点可用原配置和原目录重启，服务会独占锁定目录，检查 `state_db`、`raft_meta`、`raft_wal`、成员身份、配置日志与进度。缺少任一组件、引导中断或使用 M2 目录时会拒启，不能通过删除局部文件恢复。请保留故障目录。状态机每批同步记录集群 ID、节点 ID 和已应用日志的累计 SHA-256。启动扫描只校验到 `applied_index`，包含配置、读取、写入和重复命令。日志后缀仍由 NuRaft 判定是否提交。可用 `ctest --preset release -R statekv_state_binding --output-on-failure` 复验跨集群、跨节点以及同身份不同历史的拒启行为。整群掉电恢复尚未验收。

`ctest --preset release -R statekv_wal_fault_tests --output-on-failure` 对追加、冲突替换、压缩和整批替换逐个注入系统调用失败或进程退出。另用断电模型分别跟踪文件内容和目录项，重开时丢弃未同步写，仅覆盖已初始化的 WAL。

## M4.2 离线发布本地快照

选择已完成引导、已有应用进度的节点。先停止这一台，保留另两台在线。以下示例在仓库根目录执行，使用配置中的 2 号节点。

```bash
./build/release/statekv-server --config config/cluster.textproto --node 2 --checkpoint-only
# 输出 published checkpoint index=... 并退出后，按原配置启动
./build/release/statekv-server --config config/cluster.textproto --node 2
```

离线命令独占节点目录，不监听端口。程序先核对当前业务库、已安装快照边界和可用 WAL，再按当前已应用索引创建副本。同一索引重复发布会返回冲突，进度推进后才能生成新一代。快照位于节点目录下的 `snapshots/gen-*/db`，唯一发布依据为 `snapshots/MANIFEST`。清单格式见 [snapshot.proto](proto/snapshot.proto)，末尾附小端 CRC32C。

重启时无正式清单仍按完整 WAL 启动。有清单时，启动会核对清单、每个文件、业务库身份和进度，并在 WAL 中核对快照处的任期、配置和前缀。校验失败时保留目录排查。发布失败后可能留下未引用目录，改名后目录同步失败也可能留下完整的新清单。不要根据目录名猜测当前版本。

离线发布本身不触发日志回收。副本可能与源库共享 SST 硬链接，不要原地编辑文件。此功能不能修复缺失的业务库，也不支持把副本直接复制给其他节点。可运行 `ctest --preset release -R 'statekv_(snapshot|raft_tests)' --output-on-failure` 复验。

## M4.3 在线快照安装

当 Follower 缺少的日志早于 Leader 可供复制的第一条日志时，NuRaft 可以改用快照。普通节点的离线发布不会主动删除历史日志，所以只执行 `--checkpoint-only` 不会强制其他节点安装快照。

1. Leader 按对象号发送清单和文件，每块最多 64 KiB。一个发送会话固定读取同一代。
2. Follower 在独立目录校验分块、文件、数据库身份和已应用进度。重绑节点身份后，创建只读副本 `snapshots/gen-*/db` 和可继续写入的 `work` 库。
3. NuRaft 暂停应用后，节点复核任期与提交进度，先将安装意图同步写入 `raft_meta`，再切换 WAL 边界和业务库。节点保留本地身份与投票。若中途退出，下次启动会先处理意图，再开放服务。
4. 安装成功后，`raft_meta` 中的 `installed` 决定工作库所在的代，`snapshots/MANIFEST` 指向最新发布的只读副本。后续离线发布可能让两者指向不同的代。请保留整个节点目录，包括原始 `state_db`，不要按目录时间或名称清理。

以下测试使用三个真实节点进程。测试节点自动创建快照并实际回收 WAL，长期离线节点随后通过 NuRaft 接收快照。接收端安装后继续复制，重启并当选 Leader，再检查值、revision 和写入去重。中断场景在 WAL 切换后、快照清单改名前终止接收进程。

```bash
ctest --preset release -R '^statekv_recovery_snapshot' --repeat until-fail:3 --output-on-failure
ctest --preset release -R '^statekv_install_faults$' --output-on-failure
```

## M4.4 自动快照与 WAL 回收

生产节点每新增 10000 条已提交日志触发一次快照，按日志索引计数，包含日志读和配置项。三名投票成员就绪且状态机持久进度与请求位置一致时才会创建。快照同步创建、校验和发布会暂停应用，实际开销随库大小而变化。

例如最新快照位置为 20000，NuRaft 请求回收到 15000。索引 15001–20000 的 5000 条日志仍可供落后副本复制，20000 之后的日志也会保留。若跟随者需要更早的记录，NuRaft 会改用快照追赶。

- 发布成功后才允许常规回收。回收前重新核对日志任期、配置和 SHA-256 前缀，将新旧边界同步写入 `raft_meta`。重启以 WAL 清单中的实际边界为准，复算所保留的日志，并在快照位置和业务库应用位置核对摘要。
- 发送会话持有旧代时推迟删除。自动快照代内的清单用于识别目录归属，外层 `snapshots/MANIFEST` 决定正式快照。启动校验后可清理未引用且带有效归属标记的自动快照。含 `work` 的目录、未能确认归属的残留文件会保留。
- 回收后请使用支持该边界记录的版本重启。旧版本可能拒绝加载已经压缩的目录。不要单独恢复某份清单或删除某个存储组件。

测试程序对快照场景使用间隔 12、保留 4，验证 WAL 清单的边界从 8 推进到 20，以及历史文件实际被删除。上述 `statekv_recovery_snapshot` 系列还覆盖短期离线日志追赶、快照同步错误、WAL 清单切换前后进程退出。进程退出测试不等同于硬件断电实验。

## M4.5 整群重启与单键历史检查

在已完成 Release 构建的目录运行以下命令。测试自行创建临时目录和回环端口，无需启动常驻服务。

```bash
ctest --preset release -R '^statekv_history_model$' --output-on-failure --no-tests=error
ctest --preset release -R '^statekv_restart_history$' --repeat until-fail:3 --output-on-failure --no-tests=error
```

1. 写入 A，让一个副本离线，等另外两个节点实际回收旧日志。离线副本通过快照追赶后，正常关闭三个进程，换顺序从原目录重启。读取 A，并用原请求重试，版本必须保持不变。
2. 六个客户端基于同一版本并发 CAS，只能有一个成功。随后代理截断下一次 CAS 的回包，强杀三个进程。重启后先读再重试，检查写入至多生效一次、冲突重试返回原版本，以及删除、重建和旧请求的行为。
3. 停写并关停后，测试程序依据各节点的安装记录只读打开当前业务库。三个节点必须具有相同的应用索引、日志前缀、业务记录和完整去重记录。单独核验节点身份。

`tests/history/model.py` 只检查本场景的单键短历史，假设初始为空且客户端未注册。它按调用和完成时间枚举允许的顺序，重叠操作可交换，未收到回复的写可能已生效。单测含旧值回读、两个 CAS 同时成功、重复执行和冲突版本漂移等反例。集群测试失败时保留临时目录中的节点日志和 `history.jsonl`。该用例覆盖进程退出，未模拟物理断电。

ASan 测试节点对 brpc 1.18.0 的 bthread 键表池使用对象级 LSan 标记。该版本的 `Server::Join` 销毁池内容后有意保留池对象，避免仍在运行的 bthread 访问已释放内存。标记仅链接到 ASan 的 `statekv-recovery-node`，生产服务不受影响。

## M4.6 同步三节点性能基线

[压测构建、短跑与完整实验](tests/bench/README.md) 使用独立的 `kv_bench` 客户端。记录日志读和同步写吞吐、逻辑请求延迟、错误及资源占用。杀主测试逐笔核对已确认写，并在旧节点重新入群后比对三副本。压测目标默认关闭。

2026-12 的单机三进程实验使用 8 个逻辑 CPU 和共享磁盘。原版 `e7209d3` 的 21 轮稳态测试中有 7 轮出现失败。5 轮杀主后逐键核对 41,464 条已确认写，未发现丢失，另有 76 条写入结果未知。分块读取等改动后沿用旧客户端复测 Put 并发 1、8、32，各跑一轮，689,036 次请求均成功。Put-32 的 P99.9 仍达 598 ms。复测没有覆盖读、混合负载和杀主恢复。

## M5 WAL 优化与接入边界

- [独立 WAL 实验](tests/bench/README.md#独立-wal-组提交实验) 测量批量上限对同步次数和吞吐的影响。生产路径仍由 [DiskLogStore](src/raft/disk_log_store.cpp) 同步追加，NuRaft 判定提交。
- [同步边界测试](tests/unit/disk_log_sync_test.cpp) 在 Release 构建中拦截刷盘，验证复制读取不会提前获得记录，注入 EIO 后追加失败且索引不前进。
- [多日志探针](tests/m0/raft_probe.cpp) 验证 NuRaft 3.0.0 对一批日志逐条预提交和应用，最终回调只返回末条结果。接入前需验证每条请求与本地应用结果的关联，覆盖换主、超时及关闭。单节点内存探针无法验证多数派持久化。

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

需要 Linux、支持 C++17 和 Sanitizer 的编译器、CMake 3.20+、Ninja、OpenSSL 开发库（≥ 1.1.1，系统库，不放入本地前缀）、pkg-config 和 Python 3.8+。默认开启 V4 目标，需要本地依赖前缀 `third_party/install` 中的 Protobuf 3.6.1、RocksDB 10.6.2、brpc 1.18.0、NuRaft 3.0.0 和 GoogleTest；不安装依赖时可用 `-DSTATEKV_BUILD_V4=OFF` 只构建公共基础库。brpc 集成测试和三节点集群测试在 ASan/UBSan 与 Release 下构建运行；TSan 只覆盖自有线程模块与 M0 验收，原因见本地 `knowledge/rules.md` §4 与本地 `docs/M1-progress.md`。

```bash
git clone --branch dev_zjh https://github.com/yishian6/StateKV.git
cd StateKV
cmake --preset debug-asan
cmake --build --preset debug-asan -j2
ctest --preset debug-asan --output-on-failure
```

如果旧构建缓存仍指向系统库，先核对本地依赖前缀，再运行 `cmake --preset debug-asan -U'Protobuf_*' -U'GTEST_*'` 重新查找。

将预设替换为 `debug-tsan` 或 `release` 可切换线程检测或发布配置，构建产物位于 `build/<预设名>/`。本机系统 `ctest` 3.16 不支持 `--preset` 且会静默报告 0 个测试，需要使用 CMake 3.20+ 自带的 `ctest`；本仓库的 `.tools/bin/ctest` 需配合 `PYTHONPATH=.tools`。

### M3 节点恢复验证

构建 release 预设后，可单独运行以下检查。

```bash
ctest --preset release -R 'statekv_(wal|three_node_cluster|state_binding|recovery_)' --output-on-failure
```

[三进程恢复测试](tests/cluster/recovery_test.py) 使用独立的 `statekv-recovery-node`，段大小为 1 KiB。测试分别中断两个跟随者，在离线期间写入多段数据，验证短尾截断、追赶和换主去重。另一个场景制造跨段的未提交后缀，验证换主覆盖和再次重启后的读取结果。

Release 在测试节点中包装系统调用，模拟 WAL 写入、日志与清单同步、两套 RocksDB 日志同步失败和刷盘后退出。失败现场路径会打印在测试输出中。生产服务保持 64 MiB 段大小，不链接注入代码。ASan/UBSan 覆盖跟随者、冲突和在线快照恢复，TSan 不运行 brpc 集群。模拟断电仅覆盖 WAL，快照安装测试覆盖进程中断与系统调用错误。

## 目录结构

| 位置 | 职责 |
| --- | --- |
| [include/statekv/common/](include/statekv/common/) 与 [src/common/](src/common/) | 公共状态、类型、可注入时钟、CRC32 和文件描述符所有权 |
| [proto/](proto/) | V4 业务命令与对外 KV 协议 |
| [include/statekv/kv/](include/statekv/kv/) 与 [src/kv/](src/kv/) | V4 状态机、CAS 与写去重 |
| [include/statekv/service/](include/statekv/service/) 与 [src/service/](src/service/) | 有界请求队列、单 worker 顺序 apply 与关停 |
| [include/statekv/rpc/](include/statekv/rpc/) 与 [src/rpc/](src/rpc/) | brpc 入口校验、命令构造与响应映射 |
| [include/statekv/config/](include/statekv/config/) 与 [src/config/](src/config/) | 三节点文本配置加载与校验 |
| [include/statekv/raft/](include/statekv/raft/) 与 [src/raft/](src/raft/) | NuRaft 适配、磁盘日志、持久元数据与提案队列 |
| [src/wal/](src/wal/) | 自研分段 WAL、MANIFEST 与恢复核心 |
| [apps/](apps/) | `statekv-server` 节点入口与 `statekv-cli` 客户端 |
| [config/cluster.textproto](config/cluster.textproto) | 本机三节点配置示例 |
| [tests/unit/](tests/unit/) | 状态机、请求生命周期、磁盘日志适配与配置单元测试 |
| [tests/integration/](tests/integration/) | brpc 回环、并发 CAS、响应丢失与关停集成测试 |
| [tests/cluster/](tests/cluster/) | 三进程集群、Leader 路由、并发 CAS、杀主与持久化恢复测试 |
| [tests/storage/](tests/storage/) | 分段 WAL、滚动与崩溃恢复边界测试 |
| [tests/m0/](tests/m0/) | M0 依赖集成验收 |
| `docs/` | 本地设计、验收与排错记录，当前不入库 |

客户端和压测程序位于 [apps/](apps/)，短历史检查位于 [tests/history/](tests/history/)。

## 持续集成与发布

分支推送和 Pull Request 会运行 ASan/UBSan 与 TSan 配置的构建检查。推送 `v*` 标签且检查通过后，工作流会用 Release 预设构建并发布源码归档。由于 M0 及后续 V4 测试依赖本地第三方库前缀，CI 的测试步骤在依赖引导脚本入库后恢复。研发设计文档放在本地 `docs/`，由 Git 忽略规则和 CI 检查保护。

代码约束与开发流程见 [AGENTS.md](AGENTS.md)，工作流定义见 [GitHub Actions 配置](.github/workflows/ci.yml)。
