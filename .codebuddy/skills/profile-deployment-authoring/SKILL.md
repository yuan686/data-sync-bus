---
name: profile-deployment-authoring
description: "编写项目画像 deployment.md（部署域）的格式规范：按「键 | 取值 | 来源/依据」三列表格填环境分级/部署形态/CI-CD/发版方式等取值，键列固定、取值注明来源让取值可信度可审计。This skill should be used when 填写/修改项目画像 deployment.md，或技术方案设计涉及发版/环境/部署决策时。"
---

# profile-deployment-authoring：部署域画像编写

## 一、格式

`deployment.md` 是单表格「键 | 取值 | 来源/依据」，键固定：

环境分级（dev/test/sit/uat/prod）/ 部署形态（K8s/容器/裸机）/ 网关·负载 / CI-CD 平台 / 发版方式（自动/人工）/ 配置中心·注册中心。

- 「键」列固定，**不增删键**。
- 「取值」列填本项目取值。
- 「来源/依据」列注明来源（语义见 §三）。

## 二、填写流程

1. 读 `.codebuddy/project-profile/deployment.md` 模板，拿到键清单。
2. 听人工描述项目（环境分级、部署形态、发版方式、CI-CD 等）。
3. 逐键填「取值」，再填「来源/依据」。

## 三、来源/依据（可审计列）

取值来源三选一：`压测` / `线上监控` / `估算`（或注明部署文档/配置来源）。

核心：让取值可信度可审计——每个部署取值都能追溯到「怎么得来的」，不凭空填。
