---
name: profile-workspace-authoring
description: "编写项目画像 workspace.md（工作区域）的格式规范：填前后端代码存放目录名 + 工程清单（工程名/端/可改只读边界），目录名与边界是画像取值、不照搬模板默认、不预设唯一可改。This skill should be used when 填写/修改项目画像 workspace.md，或流水线 agent 需要定位代码目录与工程边界时。"
---

# profile-workspace-authoring：工作区画像编写

## 一、格式

`workspace.md` 分两节：

1. **存放位置**（`键 | 取值 | 说明`）：前端代码目录 / 后端代码目录。
2. **工程清单**（`工程名 | 端 | 可改/只读 | 说明`）：逐项列工程 + 可改/只读边界。

## 二、填写流程

1. 读 `.codebuddy/project-profile/workspace.md` 模板。
2. 填「存放位置」——填**目录名**（如 `yc-front-end`），这是画像取值，其他项目可能是 `front-code`、`backend-code`，**不照搬模板默认**。
3. 填「工程清单」——逐项列工程 + 可改/只读。
4. 核对「可改/只读」是本项目边界，**不预设「唯一可改 + 其余只读」**。

## 三、可改/只读（边界，可审计）

分层：**前后端分离存放、按工程根组织是通用原则**（通用规约 `NAM-301`/`302`/`304`/`305`/`306`，见 `.codebuddy/rules/stacks/generic/workspace-layout.md`）；**具体目录名、工程名、可改/只读边界是画像取值**，本项目自己声明。

核心：让流水线 agent 直接从「查画像取值」定位代码，不用「搜索探路」；边界写清哪些工程可改、哪些只读参考。
