# PRD 产物格式（真相源，sync-update-prd 与 query-prd 共用）

本文件中 CRM 项目、工程、页面、接口、字段、权限、日期和交互规则均为虚构示例。实际 PRD 不得照抄；每条现状必须来自当前可读代码或已确认需求，并附来源。

本文件是 `prd/` 目录的**格式真相源**。sync-update-prd 按此模板落盘，query-prd 按此结构查询，validate-prd.ps1 按此 marker 校验。

## 目录结构

```text
prd/
├── README.md                       # 前端主笔（含后端资源组概述）
├── pages/
│   └── 01-crm-subscription-list.md
└── appendix/
    ├── api-inventory.md            # 后端产
    ├── enum-dictionary.md          # 后端产
    └── page-relationships.md       # 前端产
```

前后端分工：前端产 `pages/` + `README.md` + `page-relationships.md`；后端产 `api-inventory.md` + `enum-dictionary.md`。

## 1. README.md

```markdown
# 外采商城 — 产品需求文档（PRD）

> **同步锚点** · 2026-11-23 10:30
> - crm-system: `a3f9c12`
> - common-basic-platform: `b7d2e45`（只读）
> - saas-crm-backend: `c1f8a90`
> - saas-iam-backend: `d4e6b12`

## 系统概述
外采商城为集团采购人员提供商品采购、订单跟进、售后处理与订阅管理的一站式入口。

## 模块总览

| 模块 | 页面 | 核心功能 | 后端资源组 |
|------|------|---------|-----------|
| 订阅管理 | 订阅列表、订阅详情 | 订阅查询、跟进、状态流转 | subscription |

## 页面清单

| # | 页面 | 路由 | 模块 | 子应用 | 文档 |
|---|------|------|------|--------|------|
| 1 | 订阅列表 | /crm/subscription/list | 订阅管理 | crm-system | [→](./pages/01-crm-subscription-list.md) |

## 全局约定

### 权限模型
- 采购员：仅见本人创建订单与订阅。

### 通用交互模式
- 所有删除操作二次确认；列表默认按创建时间倒序，每页 20 条。
```

锚点约定：`同步锚点` 行记录同步时间与本次实际检查到的各工程本地 HEAD；未检查的工程写明原因。它不表示远端最新，也不代表创建了 Git commit。

## 2. pages/<页>.md（每页五章）

```markdown
# 订阅记录列表

> 路由 `/crm/subscription/list` · 模块「订阅管理」 · 子应用 `crm-system`

## 概述
订阅列表查询页，支持按客户/状态筛选，是「跟进订阅」的入口。

## 字段

| 字段 | 必填 | 说明 |
|------|------|------|
| 客户名称 | 否 | 搜索条件，模糊匹配 |
| 订阅状态 | 否 | 搜索条件，下拉单选，枚举见 enum-dictionary#订阅状态 |

| 列 | 说明 |
|----|------|
| 客户名称 | — |
| 订阅状态 | 状态标签，颜色见 enum-dictionary#订阅状态 |

| 按钮 | 可见条件 | 行为 |
|------|---------|------|
| 跟进 | 状态=生效中 | 跳转跟进页，带 subscriptionId |

## 交互
- 进入页面 → 自动加载第一页（20 条/页，按创建时间倒序）
- 点「搜索」→ 按条件重查并回到第一页
- 已取消订阅默认不显示，勾「含已取消」后显示

## 依赖接口
`api-inventory.md#subscription-list`（列表查询，分页）

## 页面关系
- From：客户详情页（带 customerId 预筛选）
- To：订阅详情 / 跟进页（带 subscriptionId）
```

## 3. appendix/api-inventory.md（后端产）

```markdown
# API 全量清单

| 接口标识 | Method | Path | 所属服务 | 业务说明 |
|---------|--------|------|---------|---------|
| subscription-list | GET | /api/subscription/list | saas-crm-backend | 订阅列表分页查询 |
| subscription-advance | POST | /api/subscription/advance | saas-crm-backend | 订阅跟进（推进状态） |
```

锚点约定：`接口标识` 即 `#锚点`，页面「依赖接口」引用 `api-inventory.md#接口标识`，不复制字段。

## 4. appendix/enum-dictionary.md（后端产）

```markdown
# 枚举 / 状态码字典

| 枚举名 | 值 | 业务含义 | 定义来源 |
|--------|----|---------|---------|
| 订阅状态 | 0 | 待生效 | 后端常量 SubscriptionStatus |
| 订阅状态 | 1 | 生效中 | 后端常量 SubscriptionStatus |
| 订阅标签色 | 生效中=绿 | 仅前端展示用 | 前端 valueEnum（展示枚举） |
```

规则：值域与业务含义以后端常量为权威；纯 UI 展示层枚举标「展示枚举」。

## 5. appendix/page-relationships.md（前端产）

```markdown
# 页面导航图

| 源页面 | 目标页面 | 携带参数 | 说明 |
|--------|---------|---------|------|
| 客户详情 | 订阅列表 | customerId | 预筛选该客户订阅 |
| 订阅列表 | 订阅详情 | subscriptionId | 行操作「详情」 |
```
