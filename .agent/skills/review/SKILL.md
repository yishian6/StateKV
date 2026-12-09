---
name: review
description: 在提交或合并前对代码变更做 C++17 工程质量、架构边界与测试充分度评审。当用户要求“review、代码审查、自查改动、合并前把关”时使用。
---

# 代码评审（Code Review）

目标：守住架构边界、代码可读性与测试质量，防止临时妥协演变成技术债。

## 1. 先看变更全貌

- 读取 `git diff`（或指定提交范围），结合 `docs/architecture.md` 确认改动是否落在预期模块内。
- 涉及 Raft / Storage / 并发核心语义变更时，先同步触发 `audit` skill 做不变量体检。

## 2. 评审四维度

### 维度 A：范围与架构边界
- 是否越界引入冻结范围外的功能（分片、动态成员变更、自研网络库等）？
- 依赖方向是否合法？检查 `CMakeLists.txt` 和新增 `#include`：
  - `statekv_raft` 不得依赖 `net/` 或 `storage/` 具体实现。
  - `statekv_kv` 不得依赖 `raft/` 或 `net/`。
- 是否破坏单所有者并发模型（例如在状态机/Raft 中新增不必要的锁）？

### 维度 B：C++17 工程质量与健壮性
- **生命周期与所有权**：文件描述符是否用 `UniqueFd`？异步回调是否避免捕获悬垂 `this` 或裸连接指针？
- **错误处理**：是否显式检查所有 `Status`、Protobuf 解析结果、系统调用返回值？错误信息是否带上下文（`node_id` / `term` / `index` / `errno`）？
- **边界与防御**：整数溢出、空字符串 Key、超大 Frame/Value、空数组/边界 `index == 0` 是否安全？
- **可读性**：函数是否过长（建议单函数逻辑清晰、早返回减少深层嵌套）？命名是否与设计文档术语一致？
- **编译洁净度**：`-Wall -Wextra -Wpedantic` 下是否零警告？

### 维度 C：测试与可观测性
- 新功能或修复是否附带对应测试？
- 测试是否同时覆盖**失败路径与边界条件**（如网络断连、半包粘包、CAS 冲突、旧请求重放、截断损坏），而不仅测“Happy Path”？
- 关键状态转移（角色变化、任期变更、快照触发、致命错误）是否有结构化日志？是否避免默认打印完整 `value` 内容？

### 维度 D：提交卫生
- 是否混入了无关格式化改动、调试打印、临时文件或注释掉的死代码？

## 3. 评审输出格式

按严重等级分类，每条必须给出 `文件:行号` 与可执行修改建议：

```text
## Review 结论：<APPROVE / REQUEST_CHANGES>

### [Blocker] 必须修改（破坏架构/正确性/安全）
- `src/raft/raft_core.cpp:105`: 直接 `#include <sys/socket.h>` 破坏模块隔离，请改为通过 `Transport` 接口发送。

### [Major] 强烈建议修改（健壮性/测试缺失）
- `src/net/codec.cpp:48`: 未在 `resize()` 前校验 `payload_length <= max_frame_bytes`，恶意或异常包会触发 OOM。

### [Nit] 可选优化（可读性/风格）
- `include/statekv/kv/command.h:12`: 建议给 `Command` 字段补充默认成员初始化。
```
