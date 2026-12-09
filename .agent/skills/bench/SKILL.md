---
name: bench
description: 指导 StateKV 的基准测试、性能剖析（perf/strace）与优化对比（Group Commit / ReadIndex），确保所有压测数据真实可复现且不破坏持久性与一致性语义。在进入 P6 压测、调优或整理 docs/benchmark.md 时使用。
---

# 压测与性能剖析流程（Bench）

核心原则：**无基线不优化，无证据不归因，严禁牺牲持久化/一致性换取虚假吞吐。**

## 1. 可靠性红线（绝不可越界）

- 禁止通过关闭或绕过 `fdatasync`/`fsync` 将其包装成“性能优化”。
- 实现 **Group Commit（E5）** 时，客户端 ACK 必须等待包含该日志的批次刷盘完成之后才能发送。
- 实现 **ReadIndex（E6）** 时，必须验证当前任期已提交条目 + Quorum 心跳确认领导权 + `lastApplied >= readIndex`；禁止用未证明安全的本地 Lease 替代。
- 如实标注实验拓扑（如“单机三进程，无跨机网络 RTT”），严禁宣称为跨机房/生产集群性能。

## 2. 锁定测试环境与变量

每次压测必须先采集并记录固定环境信息：
- 硬件与系统：CPU 型号与核数、内存、磁盘介质（NVMe/SATA/SSD）、Linux 内核版本。
- 构建方式：必须使用 `cmake --build --preset release`（`-O2`，**不得**在 ASan/TSan 下出性能报告）。
- 压测参数：节点数（3）、Value 大小（如 256B / 1KB）、读写比例、并发客户端数（1 / 8 / 32 / 64）、是否启用同步刷盘、预热时长与正式采样时长。

## 3. 瓶颈定位（优化前必做）

在写优化代码前，先在基线版本上采集真实剖析证据：
- 系统调用与刷盘耗时：`strace -c -f -p <pid>`（重点看 `fdatasync`/`write` 次数与时间占比）。
- CPU 热点与调用栈：`perf record -g -F 99 -p <pid> -- sleep 20 && perf report`。
- 进程资源占用：`pidstat -u -r -d 1 -p <pid>`（CPU、RSS、磁盘吞吐）。

## 4. 对照实验矩阵（对应 docs/design.md §18）

| 实验 | 内容 | 必报指标 |
|---|---|---|
| **E1** | 1 / 8 / 32 / 64 客户端并发 | 成功 QPS、P50 / P95 / P99、错误率、CPU%、RSS |
| **E2** | 单条 AppendEntries vs 有界批量复制 | RPC 次数、吞吐、P99 |
| **E3** | Leader `kill -9` 宕机与重选 | 首次恢复成功请求耗时、未知结果数、已确认写入丢失数（必为 0） |
| **E4** | 长期写入触发快照前后 | WAL 体积变化、快照停顿耗时、重启恢复耗时 |
| **E5（推荐）** | 单条 `fdatasync` vs Group Commit | `fdatasync` 次数下降比例、QPS 提升、P99 变化 |
| **E6（可选）** | 日志 Get vs ReadIndex | 读 QPS、磁盘写入量、线性一致性校验结果 |

## 5. 产物归档

所有真实数据（含复现命令）整理写入 `docs/benchmark.md`，每个实验至少跑 3 轮取稳定中位数，严禁估算或填补未实测数据。
