# 文件职责地图

## 本仓库文件

| 路径 | 职责 | 真相源性质 |
|------|------|-----------|
| `.codebuddy/spec-engineering/pipeline/protocol.md` | 通用节点表（5 列）+ 扩展点 + 流程规则（门禁红线/核心铁律/变更协议） | 编排事实 |
| `.codebuddy/spec-engineering/pipeline/scripts/check-pipeline-artifacts.ps1` | 阶段出口校验 + 漂移自检（`-CheckDrift`）+ 白名单派生 + 出口校验派生 | 校验逻辑 |
| `.codebuddy/spec-engineering/pipeline/scripts/validate-artifacts.ps1` | 产物结构校验（结论层 + 分族校验器 dispatch） | 校验逻辑 |
| `.codebuddy/agents/*.md`（13 个） | 角色声明：frontmatter（定义+权限）+ 职责段 + 权限段 + 红线 | 角色事实 |
| `.codebuddy/skills/requirement-pipeline/SKILL.md` | 流水线运行入口 + 协作编排（每节点步骤 + 完成条件语义） | 流程事实 |
| `.codebuddy/skills/*/`（各 artifact/操作 SKILL） | 产物格式规范、操作手册 | 各领域真相源 |
| `.codebuddy/project-profile/*.md`（6 域） | 项目画像模板 | 画像模板 |
| `.codebuddy/rules/{core,gates,profile-bootstrap,profile-on-demand}.md` | 总则 / 门禁映射 / 每次加载的启动红线 / 按需加载入口 | 通用约束入口 |
| `.codebuddy/rules/stacks/{generic,spring-cloud,vue-vite}/` | 分栈条文（带 frontmatter 供原生按需加载） | 通用约束 |
| `.codebuddy/rules/project/` | 项目自加规则（覆盖推荐/参考级、扩展自有规则） | 项目约束 |
| `harness-init/harness-init.ps1` | 初始化：从本仓库 `.codebuddy/`（或旧的根目录布局）复制资产到目标项目 `.codebuddy/` | 脚手架 |
| `.codebuddy/.harness-init-manifest.json` | 初始化器生成的受管文件路径、摘要、外部 skill 声明和总纲基线；不手工编辑 | 运行状态 |
| `harness-init/codebuddy-template.md` | 生成目标项目 `CODEBUDDY.md` 总纲 | 脚手架 |
| `harness-init/placeholder-map.json` | 占位符唯一真相源。目标项目里的 `.codebuddy/placeholder-map.json` 仅在与源映射完全相同时自动清理；不同内容会保留并提示人工确认 | 脚手架 |

## 部署后（目标项目）布局

```
<repo>/
  .codebuddy/
    agents/                 ← 13 个角色声明
    skills/                 ← 通用 skill
    rules/                  ← 通用规约（profile-bootstrap 每次加载，其余 IDE 按需；CLI 不加载无 paths 的按需规则）
    project-profile/        ← 6 个画像域（项目填）
    spec-engineering/pipeline/  ← protocol.md + scripts/
  openspec/changes/<id>/    ← 各需求的产物目录
  CODEBUDDY.md              ← 总纲（索引文档）
```

## 操作类 SKILL 分工

| SKILL | 用途 |
|------|------|
| `update-harness-framework` | 改框架（protocol/SKILL/agents/脚本/画像模板）的安全手册 |
| `profile-*-authoring`（6 个） | 填各画像域的格式规范 |
| `intent-team-dispatch` | 交付类任务按意图组队，确认后再派角色 |
| `requirement-pipeline` | 跑流水线 |
| `multi-role-verification` | 多岗位审查、验收、核验时派角色，必要时加派处理或修复 |
| `harness-framework-guide`（本 SKILL） | 知识问答（是什么/为什么） |

## 关键校验

`check-pipeline-artifacts.ps1 -CheckDrift` 校验：
- SKILL 节点集 == protocol 节点表
- 阶段 switch 的 case 集合 == 节点表（case 内部断言不在此列）
- 节点表责任角色 ⊆ agents.name
- 画像注册表字段（挂载点、优先级在同一挂载点内唯一、责任角色）+ 注册表节点 == §三 标题 + §二 覆盖节点 ID ∈ 通用节点表
