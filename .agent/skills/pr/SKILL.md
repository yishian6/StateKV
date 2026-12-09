---
name: pr
description: 在完成一定功能单元或由人明确拍板后，将改动整理为清晰的单一职责 Commit/PR，写清职责、依赖、风险和证明。仅在用户要求“提交、commit、拆 PR、准备合并、发版”或完成完整功能闭环并经人确认时使用；严禁零散小改自动提交。
---

# PR 与提交流程

核心原则：**不因零散小改就提交；至少完成一个可独立验收的功能单元，或由人明确判断可以提交时，才进入本流程。** 每个最终提交只做一件事，可独立编译、独立通过测试、独立回滚，且所有结论都有命令证据。

## 0. 提交时机与人工拍板红线（必须先检查）

1. **禁止零散自动提交**：修改几行代码、局部调试、试错重构或功能尚在半成品状态时，改动只保留在工作区，**严禁擅自执行 `git commit` / `git push`**。
2. **合法触发条件（满足其一）**：
   - 完成了 `docs/roadmap.md` 中的一个完整功能切片 / 可独立验收的子功能（例如“完成 RaftLog 逻辑索引及单测”），且构建与测试已全绿；
   - **由人明确拍板触发**（如指令“可以 commit 了”“整理提交”“拆 PR”）。
3. **提交前先给清单等人确认**：先输出拟提交的文件清单、拆分方案（如需要拆）及 Commit 信息草稿，**经人确认后再执行 `git commit`**（除非用户明确说“直接提交”）。
4. **过程小改归并**：围绕同一功能的多次修修补补（修编译警告、补边界单测、调命名）应留在同一次逻辑提交中，不要切成碎片 commit。

## 1. 先看清改了什么

- 查看现状与变更：`git status`、`git diff --stat`。
- 摸清影响面：涉及哪些静态库模块（`common / proto / kv / raft / storage / net / server / client`）、是否改动持久化格式或 Proto 协议。
- 若一次积攒的改动同时混合了多个不相关关注点（例如“修了一个旧 Bug + 写了新功能 + 改了构建配置”），先给出拆分计划（职责 / 依赖 / 顺序 / 规模），等人确认后再拆分提交。

## 2. 拆分原则（仅在确实混合多职责时拆）

- 常用顺序：`build`（工具链/依赖） → `fix`（前置修复） → `refactor`（不改行为的重构） → `feat`（完整功能切片） → `test`（专项模拟/故障测试） → `docs`（设计/压测文档）。
- 每个提交都必须可独立编译并通过 `ctest`，`main` 分支随时处于绿灯状态。
- 分支命名：`<type>/<scope>`（如 `feat/raft-election`、`fix/wal-tail-truncate`）。

## 3. Commit 模板

```text
<type>(<scope>): <一句话结论>

职责：完成了什么功能/修复、为什么改
依赖：基于哪个 PR/Commit；无依赖写“无”
风险：等级（低/中/高）+ 影响面依据 + 回滚方式
证明：跑过的构建与测试命令及关键结果
```

- `type`：`feat / fix / refactor / test / docs / build / perf / chore`
- `scope`：`common / proto / kv / raft / storage / net / server / client / sim / bench`

## 4. 提交前验收门禁

按改动模块运行对应门禁，**留存命令输出摘要写入 Commit 的“证明”栏**：

```bash
# 基础必跑（所有代码改动）
cmake --build --preset debug-asan -j
ctest --preset debug-asan --output-on-failure

# 改动 src/raft/ 或 src/kv/ 时追加：确定性模拟多随机种子回归
./build/debug-asan/tests/simulation/raft_sim_test --gtest_filter="*"

# 改动 src/net/ 或 src/server/ 时必跑：数据竞争检测
cmake --build --preset debug-tsan -j
ctest --preset debug-tsan --output-on-failure
```

若涉及三进程集成或脚本改动，追加跑一遍 `scripts/start_cluster.sh` 读写验证并清理临时数据目录。

## 5. 合并与收尾

- 合并优先使用 `--ff-only`，保持提交历史线性清晰。
- 确认 `build/`、`data/`、临时 `*.tmp` 文件未被误提交（核对 `git status` 与 `.gitignore`）。
- 推送后核对远端提交列表，别只看命令返回 0。

## 6. 汇报格式

每次提交/PR 收尾固定一句话：
`完成了什么 / 验证证据（命令+通过数） / 风险与遗留 / 下一步`
