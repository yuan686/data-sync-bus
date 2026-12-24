---
name: harness-framework-guide
description: "harness 规约工程框架的知识问答手册：回答框架定位、核心架构（三类事实三分/单一真相源）、目录结构、16 个通用节点与门禁、扩展点机制、6 个画像域、各文件职责、常见问题等。This skill should be used when 需要理解或向他人解释 harness 框架是什么、怎么设计、某文件/机制干什么，或排查框架相关问题需要知识查证时（注意：怎么「操作」改框架/填画像用对应的操作 SKILL，本 SKILL 只做知识查证）。"
---

# harness-framework-guide：框架知识问答

## 一句话定位

一套可复用的「多 agent 需求流水线 + 规约工程」框架：通用部分（流程骨架 / 红线 / 产物格式）跨项目不变，用「项目画像」承载项目差异，可一键 `harness-init` 到新项目。

## 核心架构：三类事实三分

| 事实 | 唯一真相源 | 一句话 |
|------|-----------|--------|
| 节点事实 | `.codebuddy/spec-engineering/pipeline/protocol.md` 节点表 | 有哪些节点、谁负责、产什么 |
| 角色事实 | `.codebuddy/agents/*.md` | agent 的能力 / 职责 / 权限 / 红线 |
| 流程事实 | `.codebuddy/skills/requirement-pipeline/SKILL.md` | 每个节点怎么跑 |
| 按意图组队 | `.codebuddy/skills/intent-team-dispatch/SKILL.md` | 交付类任务如何识别意图、确认并派当前角色 |

核心原则：**唯一真相源 + 派生 + 自检**，交叉处只引用不复制。详细见 `references/architecture.md`。

## 目录结构

| 目录 | 内容 |
|------|------|
| `.codebuddy/rules/` | 通用规约（`core` 总则、`gates` 门禁映射、`profile-bootstrap/on-demand` 加载入口、`stacks/` 分栈条文；三级分级，项目规则在 `project/`） |
| `.codebuddy/project-profile/` | 项目画像模板（6 域：backend/frontend/scale/deployment/pipeline/workspace） |
| `.codebuddy/spec-engineering/pipeline/` | 流水线框架（`protocol.md` + `scripts/` 校验脚本） |
| `.codebuddy/agents/` | 13 个 agent 声明 |
| `.codebuddy/skills/` | 通用 skill（流水线入口 / 格式规范 / 本指南等） |
| `harness-init/` | 初始化脚手架与占位符表。源资产在本仓库 `.codebuddy/` |

## 按问题类型查证

| 想问 | 读 |
|------|-----|
| 架构、设计原则、为什么这么设计、完成条件为什么分两层 | `references/architecture.md` |
| 16 个通用节点、门禁、扩展点、6 个画像域、白名单派生 | `references/nodes-and-flow.md` |
| 某目录/文件是干什么的 | `references/files.md` |
| 常见问题（不需要某画像域怎么办、改节点要同步什么、自定义 skill 怎么授权…） | `references/faq.md` |
| **怎么操作**（改框架 / 填画像 / 扩展节点） | 用对应操作 SKILL：`update-harness-framework` / `profile-*-authoring` |

> 本 SKILL 只做「知识查证 / 解释」，不做「操作指导」——操作一律走专门的 SKILL，避免知识手册和操作手册混杂漂移。
