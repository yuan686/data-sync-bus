---
name: archive-artifact
description: 需求流水线 S8/S9 归档类产物的格式唯一真相源：change-log.md（变更报告）、retrospective.md（复盘，软产出）。api-documentation 引用已有 skill（api-documentation-standards，不重定义）。规定三层结构 + 样张。该 skill 应在 doc-iterator（S8）与 pm（S9）落盘这些产物时使用。触发词：change-log、retrospective、变更报告、复盘、归档产物格式。
---

# archive-artifact：归档类产物格式规范

本 skill 是 S8/S9 归档类产物的**格式唯一真相源**（协议 §9 指向本 skill）。doc-iterator（S8）与 pm（S9）产出这些产物时**必须按本 skill 模板落盘**。

本文件中 CRM、页面、接口、表数量、任务状态和结论均为虚构示例；必须按本次实际变更和可复核产物填写，不得照抄。没有内容时写「无」并标明检查范围；证据不足时写待确认，不推断完成。

## 0. 三条写作纪律（全产物适用）

1. 每条结论带出处（产物清单 / 门禁结论），禁止无信息量形容词。
2. 检查了明确范围且没有内容时写「无」；证据不足时写待确认。
3. 禁止凭训练知识补写「已完成」。

## 1. change-log.md（变更报告）

### 结构

| 层 | 内容 |
|---|---|
| 结论层 | 一段「变更范围 + 注意事项」 |
| 数据层 | 前后端变更清单、产物清单 |

无证据层。

### 样张

```markdown
# 变更报告 · crm-订阅记录

## 结论
新增订阅模块交付进度：后端 1 张表 + 2 接口，前端 3 处页面。注意：模块阶段单向流转，不可回退。

## 后端变更
- 新增表 {新表名}
- 新增接口 subscription/list、subscription/advance

## 前端变更
- 订阅列表 / 详情 / 跟进 三处展示进度

## 产物清单
- 见 change 目录（api-contract/ v1.0、ui-baseline.md 等）
```

### 校验

- 供 pm 在 S9 随需求单「待测试」流转附加。

## 2. retrospective.md（复盘，软产出）

> 不进门禁硬校验，是给人看的总结，不是门禁材料。

### 结构

| 层 | 内容 |
|---|---|
| 结论层 | 一段「几个问题、几个改进」 |
| 数据层 | 过程记录（阶段卡点/耗时）、问题清单、门禁结论汇总 |

### 样张

```markdown
# 复盘 · crm-订阅记录

## 结论
本轮 2 个卡点：mocks 生成滞后阻塞 FE、门禁③ DDL 等待人工耗时。改进：mocks 提前生成、DDL 更早转人工。

## 门禁结论汇总
| 门禁 | 结论 |
|---|---|
| 门禁① 需求准确性 | PASS |
| 门禁② 契约与基线冻结 | PASS |
| 门禁③ 重点复核 | PASS |
| 门禁④ 页面效果验收 | PASS |
| 门禁⑤ 登记与发版 | PASS |
```

## 3. api-documentation/<svc>/<module>.md

接口文档格式**不重定义**，走 `api-documentation-standards` skill（七要素 + 按服务拆分 + 结构校验脚本）。契约是字段真相源，接口文档派生。
