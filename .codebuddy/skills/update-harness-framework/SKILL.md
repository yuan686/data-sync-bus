---
name: update-harness-framework
description: "更新 harness 规约工程框架的安全操作手册：按「单一真相源边界」正确修改框架文件（protocol 节点表 / requirement-pipeline SKILL / agents 声明 / 校验脚本 / 画像模板），改动后跑 check-pipeline-artifacts.ps1 -CheckDrift 漂移自检验证，防止引入漂移。This skill should be used when 修改/更新 harness 框架仓库的任何编排相关文件，或需要新增/调整通用节点、流程规则、角色声明、画像模板、校验逻辑时。"
---

# update-harness-framework：框架更新安全手册

## 一、真相源边界（改什么，同步什么）

框架按「结构化 / 语义 / 声明」三分，每个事实只有一个唯一真相源，别处只引用不复制：

| 事实 | 唯一真相源 |
|------|-----------|
| 节点 id/类型/顺序/责任角色/产出/台账标记 | `.codebuddy/spec-engineering/pipeline/protocol.md` 节点表（5 列，`NODES:BEGIN/END` 标记内） |
| 挂载点位置 | `.codebuddy/spec-engineering/pipeline/protocol.md` §2 |
| 节点步骤 + 完成条件语义 | `.codebuddy/skills/requirement-pipeline/SKILL.md` |
| 角色 定义/职责/权限/红线 | `.codebuddy/agents/*.md`（frontmatter + 职责段 + 权限段 + 红线） |
| 扩展节点元信息 + 流程 + 通用节点实现覆盖 | `.codebuddy/project-profile/pipeline.md`（§一 注册表 + §二 覆盖 + §三 流程） |
| 产物白名单 / 结论清单 | 不落盘，由 `check-pipeline-artifacts.ps1` 从节点表「产出」列 + 画像注册表「产物」列运行时派生 |

## 二、改动影响面（改 X → 同步 Y）

| 改动 | 连带同步 | 验证 |
|------|---------|------|
| `protocol.md` 节点表（增删节点 / 改责任 / 改产出 / 改台账标记） | `SKILL.md` 的 `### Sx/Gx/Bx` 标题 + `check-pipeline-artifacts.ps1` 的 switch case。`-CheckDrift` 核对 case 是否覆盖节点 ID；改了台账标记或出口短语时，case 内部断言要手改 | `-CheckDrift` |
| `protocol.md` §2 挂载点位置 | 无（画像模板已改为引用，不复制位置） | `-CheckDrift` |
| `SKILL.md` 步骤 / 完成条件 | 无（但节点标题不能漂） | `-CheckDrift` |
| `.codebuddy/agents/*.md` 职责 / 权限 / 红线 | 无（责任角色只在 protocol 节点表，agent 读节点表确认自己负责的节点） | `-CheckDrift` |
| `.codebuddy/project-profile/pipeline.md` 三段 | 无（字段校验兜底：挂载点 / 优先级 / 责任角色） | `-CheckDrift` |

核心铁律：**节点编号（`S0`~`S11` / `G1` / `G2` / `B0` / `B1`）是「被广泛引用的键」**，改它必同步 `SKILL.md` 标题 + 脚本 switch，靠漂移自检兜底，不靠肉眼。`S10`、`S11` 不改已有编号。

## 三、改动流程

1. 定位改动属于哪类事实（对照 §一 边界表），确认唯一真相源文件。
2. 只改唯一真相源文件，按 §二 影响面同步连带文件。
3. 跑漂移自检验证（见 §四）。
4. 按 §五 整理提交。

## 四、验证：漂移自检

改完必跑，正反例都要过：

```
powershell -NoProfile -ExecutionPolicy Bypass -File .codebuddy/spec-engineering/pipeline/scripts/check-pipeline-artifacts.ps1 -CheckDrift
```

- 通过：输出 `=> OK (no drift)`，exit 0。
- 失败：定位 `DRIFT:` 行，修复后重跑。

自检覆盖：SKILL 节点集 == 节点表；阶段 switch 的 case 集合 == 节点表（不核对 case 内部断言）；节点表责任角色 ⊆ agents；allowedSkills 的字面技能名存在；画像注册表字段（挂载点 ∈ 3 扩展点、优先级为正整数且同一挂载点内唯一、责任角色 ⊆ agents ∪ 人工）+ 注册表节点 == §三 标题 + §二 覆盖节点 ID ∈ 通用节点表；`profile-bootstrap.md` 的编号短句与 `.cursor/rules/profile-bootstrap.mdc` 一致，其中 `SHR-*`、`QUA-405`、`QUA-406`、`QUA-407` 改为与 `shared-code.mdc` 一致；以「小需求改动和小 bug 修复」开头的那一句两份启动摘要必须相同。成员状态对账在阶段出口，不在 `-CheckDrift`。

## 五、提交规范

commit message 用「标题 + 正文分点」，正文逐条说明改动的文件与原因，参考「流水线编排真相源边界细化」的写法。
