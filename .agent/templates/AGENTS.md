# AI 协作入口

先读 [人与 AI 的协作约定](.agent/rules.md)。默认可用 `-j2` 全量编译。并行度达到 4 或以上，或预计运行时间较长，须先征得用户同意。

## 按任务选读

- 查进度看 [交接页](knowledge/progress.md)，定位模块看 [项目地图](knowledge/README.md)。涉及实现、评审或验收时查 [项目规则](knowledge/rules.md) 对应章节。
- 按需读取 `.agent/skills/<名称>/SKILL.md`。规划用 plan，排错用 bug，审计用 audit，评审用 review，注释用 comment，提交用 pr，压测用 bench。
- 项目规则决定验收标准，Skill 提供操作步骤。两者均不代替用户对高并行度或长时间任务的授权。
