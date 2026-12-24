---
name: delivery-artifact
description: 需求流水线 S4 交付类产物的格式唯一真相源：be-implementation.md（后端实现 + 契约比对 + 重点方法/SQL 实际实现）、frontend-contract-check.md（前端契约映射自检表）、ui-mapping.md（图→实现映射表）。规定三层结构 + 样张 + 契约比对表/逐字段矩阵格式。该 skill 应在 backend-developer 与 frontend-developer 落盘这些产物时使用。触发词：be-implementation、frontend-contract-check、ui-mapping、契约比对、契约映射、图映射、交付产物格式。
---

# delivery-artifact：交付类产物格式规范

本 skill 是 S4 交付类产物的**格式唯一真相源**（协议 §9 指向本 skill）。backend-developer 与 frontend-developer 产出这些产物时**必须按本 skill 模板落盘**。

以下 CRM、路径、字段、任务状态和截图都是虚构样例，只展示格式。当前实现、路径和状态必须以本次工作区实际内容为准；未检查的内容不得写成已完成。

## 0. 三条写作纪律（全产物适用）

1. 每条结论带出处（代码路径 / 契约条款号），禁止无信息量形容词。
2. 没有内容就写「无」。
3. 契约比对/映射结果以磁盘实际实现为准，禁止「已对齐」这类没有证据的断言。

## 1. be-implementation.md（后端实现 + 契约比对 + 重点实现）

> 这是 BE 唯一实现说明文件（旧 `backend-implementation.md` 已废弃，统一用本文件名）。

### 结构

| 层 | 内容 |
|---|---|
| 结论层 | 一段「任务全 Completed、契约比对零误差/有 N 差异、重点项 M 个待审」 |
| 证据层 | 契约比对差异表（有差异才写，零误差写「零误差」）+ 契约偏差段（字段/口径拿不到时登记） |
| 数据层 | 实现清单（文件/方法/说明）、重点方法/SQL 实际实现（代码片段 + SQL + DDL） |

### 样张

```markdown
# 后端实现 · crm-订阅记录

## 结论
BE 任务全 Completed，契约比对零误差，重点项 2 个待门禁③审核。

## 契约比对
零误差：全部接口字段与 api-contract/ v1.0 逐字段一致。

## 契约偏差
无。

## 实现清单
| 文件 | 方法 | 说明 |
|---|---|---|
| SubscriptionModuleMapper.java | batchAdvance | 批量推进模块阶段 |
| mapper/SubscriptionModule.xml | advanceSql | 单向流转 UPDATE |

## 重点方法/SQL 实际实现
### 1. SubscriptionModuleMapper.batchAdvance
（代码片段 + 风险说明）

### 2. advanceSql
（SQL + 索引注释）
```

### 校验

- 契约比对必须「零误差」或列差异表 + 差异处理；有差异不得报「BE Ready」。
- 契约偏差段：发现契约字段/口径拿不到（实现必须偏离契约）时登记；登记偏差必须走 `CONTRACT-CHANGE` 审批，不得「改实现不回头改契约」。
- 重点方法/SQL 实现是重点审核材料，逐条「代码+SQL+DDL」。

## 2. frontend-contract-check.md（前端契约映射自检表）

### 结构

| 层 | 内容 |
|---|---|
| 结论层 | 一句「映射逐项一致/有 N 差异」 |
| 证据层 | 差异表（有差异才写） |
| 数据层 | 逐字段矩阵完整版 |

### 样张

```markdown
# 前端契约映射自检 · crm-订阅记录

## 结论
契约字段映射逐项一致，0 差异。

## 逐字段矩阵
| 契约字段 | 前端类型定义 | 请求组装 | 响应消费 | 一致 |
|---|---|---|---|---|
| subscriptionNo | string | ✅ | ✅ | ✅ |
| progress.moduleName | string | ✅ | ✅ | ✅ |
| pageNo | int | ✅ | ✅ | ✅ |
```

### 校验

- 逐字段矩阵覆盖契约全部字段，任一「不一致」须列差异并上报 architect 走契约变更协议，不得带差异报「FE Ready」。

## 3. ui-mapping.md（图→实现映射表）

### 结构

| 层 | 内容 |
|---|---|
| 结论层 | 一句「需求截图 N 张全有落点/缺 M 张」 |
| 数据层 | 图号→实现映射表（图号/页面或弹窗/组件路径/样式落点/自检结论） |

### 样张

```markdown
# 图→实现映射 · crm-订阅记录

## 结论
需求截图 8 张全部有落点，0 缺口。

## 映射表
| 图号 | 页面或弹窗 | 组件路径 | 样式落点 | 自检 |
|---|---|---|---|---|
| 01 | 订阅列表 | views/subscription/list.vue | 12 列含进度列 | ✅ |
| 03 | 新建订阅弹窗 | components/SubscriptionCreate.vue | 720px 抽屉 | ✅ |
```

### 校验

- 需求截图逐图有落点，缺落点即「FE Ready」不成立；自检列按 `{{前端UI规范skill}}` 对应页面类型勾选。
