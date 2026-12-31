# data-sync-example-producer — republish 接口文档

| 项 | 内容 |
|----|------|
| 服务 | `data-sync-example-producer` |
| 模块 | `republish` |
| 接口范围 | 对外接口 |
| 契约来源 | `data-sync-example/producer/src/main/java/com/datasync/example/producer/controller/RepublishController.java`（基于当前代码 v1.0.7，2026-12-28） |
| 文档版本 / 更新时间 | v1 / 2026-12-28 |
| 变更记录 | v1：按认证上下文提供租户身份、移除请求中的 `tenantId`、补齐服务级七要素接口文档 |

## 一、通用约定

### 1.1 服务地址与鉴权

| 项 | 内容 |
|----|------|
| 联调环境地址 | `http://127.0.0.1:9992` |
| 生产环境地址 | 未定 |
| 路径前缀 | `/api/v1/republish` |
| 鉴权方式 | `Authorization: Bearer <EXAMPLE_AUTH_TOKEN>`，令牌由环境变量 `EXAMPLE_AUTH_TOKEN` 注入；缺失或错误返回 `401 UNAUTHORIZED` |
| 租户/上下文头 | 无客户端租户头；租户身份由服务端环境变量 `EXAMPLE_AUTH_TENANT_ID` 经认证过滤器写入 `TenantContext` |
| traceId 响应头 | `traceId`，值与响应体 `traceId`、日志 `%X{traceId}` 相同；客户端可通过 `X-Trace-Id` 传入链路标识 |
| 所需权限点 | 示例使用单一 Bearer 令牌鉴权；真实服务须接入登录认证与数据归属校验 |

### 1.2 统一响应结构

| 字段 | 类型 | 说明 |
|------|------|------|
| success | boolean | 请求是否成功 |
| code | string | 成功固定 `OK`，失败为错误码枚举名 |
| message | string \| null | 失败说明，成功时为 `null` |
| data | object \| array \| null | 业务数据，失败时为 `null` |
| traceId | string \| null | 本次链路标识，与响应头、日志中的值相同 |

成功示例：

```json
{
  "success": true,
  "code": "OK",
  "message": null,
  "data": {},
  "traceId": "a1b2c3d4e5f67890"
}
```

失败示例：

```json
{
  "success": false,
  "code": "INVALID_ARGUMENT",
  "message": "不支持的数据域: unknown-domain",
  "data": null,
  "traceId": "a1b2c3d4e5f67890"
}
```

### 1.3 错误码与状态码

| code | HTTP 状态码 | 触发条件 | 处理建议 |
|------|-------------|---------|---------|
| UNAUTHORIZED | 401 | 未配置认证凭据或 Bearer 令牌无效 | 检查环境变量与请求头 |
| INVALID_ARGUMENT | 400 | `domain` 与 `domains` 同时传入、数据域不支持或字段校验失败 | 修正请求参数 |
| NOT_FOUND | 404 | 重发批次不存在或不属于当前租户 | 核对 `batchId`、`domain` 与认证租户 |
| CONFLICT | 409 | 主键重复或违反唯一约束 | 检查已有批次 |
| BUSINESS_ERROR | 400 | Starter 抛出业务异常 | 按 message 排查业务规则 |
| INTERNAL_ERROR | 500 | 未预期异常 | 按 traceId 查服务端日志 |

### 1.4 分页与排序

本模块接口不分页：建批接口返回本次创建的批次列表（每个数据域一个批次），进度查询接口返回单个批次视图。

## 二、接口清单

| 接口名称 | 请求方式 | 请求地址 | 用途 |
|---------|---------|---------|------|
| 创建手动重发批次 | POST | `/api/v1/republish` | 按数据域创建手动重发批次 |
| 查询重发批次进度 | GET | `/api/v1/republish/{batchId}` | 查询指定批次的进度 |

## 三、接口详情

### 3.1 创建手动重发批次

**请求方式**：POST

**请求地址**：`/api/v1/republish`

**请求字段**：

| 字段 | 类型 | 必填 | 说明 | 示例 |
|------|------|------|------|------|
| domain | String | 否 | 单个数据域；与 `domains` 互斥 | example-product |
| domains | String[] | 否 | 数据域列表，最多 20 项；与 `domain` 互斥；两者都省略时为当前已配置的全部域 | `["example-product","example-product-detail"]` |

**请求示例**：

```bash
curl -X POST http://127.0.0.1:9992/api/v1/republish \
  -H 'Authorization: Bearer <EXAMPLE_AUTH_TOKEN>' -H 'Content-Type: application/json' \
  -d '{"domains":["example-product","example-product-detail"]}'
```

**响应字段**：

| 字段 | 类型 | 说明 | 示例 |
|------|------|------|------|
| success | boolean | 请求是否成功 | true |
| code | string | 业务码 | OK |
| message | string \| null | 失败说明 | null |
| traceId | string | 链路标识 | a1b2c3d4e5f67890 |
| data | RepublishBatchView[] | 本次创建的批次列表 | 见示例 |
| data[].batchId | Long | 批次主键 | 11 |
| data[].domain | String | 数据域 | example-product |
| data[].triggerType | String | `MANUAL` 或 `SCHEDULED` | MANUAL |
| data[].scopeIds | Long[] \| null | 建批范围限定，为空表示全部范围 | null |
| data[].nightOnly | Boolean | 是否仅夜间窗口执行 | false |
| data[].status | String | `WAITING`、`RUNNING`、`PAUSED`、`DONE` 或 `FAILED` | WAITING |
| data[].totalCount | Long | 建批时估算行数，非实时精确值 | 120 |
| data[].writtenCount | Long | 已写入 outbox 的行数 | 0 |
| data[].lastError | String \| null | 最近失败原因摘要 | null |
| data[].startedTime | LocalDateTime \| null | 开始执行时间 | null |
| data[].finishedTime | LocalDateTime \| null | 进入终态时间 | null |
| data[].createdTime | LocalDateTime | 建批时间 | 2026-12-28T10:40:00 |

**响应示例**：

```json
{
  "success": true,
  "code": "OK",
  "message": null,
  "data": [
    {
      "batchId": 11,
      "domain": "example-product",
      "triggerType": "MANUAL",
      "scopeIds": null,
      "nightOnly": false,
      "status": "WAITING",
      "totalCount": 120,
      "writtenCount": 0,
      "lastError": null,
      "startedTime": null,
      "finishedTime": null,
      "createdTime": "2026-12-28T10:40:00"
    }
  ],
  "traceId": "a1b2c3d4e5f67890"
}
```

### 3.2 查询重发批次进度

**请求方式**：GET

**请求地址**：`/api/v1/republish/{batchId}`

**请求字段**：

| 字段 | 类型 | 必填 | 说明 | 示例 |
|------|------|------|------|------|
| batchId | long（路径） | 是 | 批次主键 | 11 |
| domain | String（查询） | 否 | 数据域；省略时在已配置域中按当前租户查找该批次 | example-product |

**请求示例**：

```bash
curl 'http://127.0.0.1:9992/api/v1/republish/11?domain=example-product' \
  -H 'Authorization: Bearer <EXAMPLE_AUTH_TOKEN>'
```

**响应字段**：

| 字段 | 类型 | 说明 | 示例 |
|------|------|------|------|
| success | boolean | 请求是否成功 | true |
| code | string | 业务码 | OK |
| message | string \| null | 失败说明 | null |
| traceId | string | 链路标识 | a1b2c3d4e5f67890 |
| data.batchId | Long | 批次主键 | 11 |
| data.domain | String | 数据域 | example-product |
| data.triggerType | String | `MANUAL` 或 `SCHEDULED` | MANUAL |
| data.scopeIds | Long[] \| null | 建批范围限定 | null |
| data.nightOnly | Boolean | 是否仅夜间窗口执行 | false |
| data.status | String | 批次状态 | RUNNING |
| data.totalCount | Long | 建批时估算行数 | 120 |
| data.writtenCount | Long | 已写入 outbox 的行数 | 35 |
| data.lastError | String \| null | 最近失败原因摘要 | null |
| data.startedTime | LocalDateTime \| null | 开始执行时间 | 2026-12-28T10:40:05 |
| data.finishedTime | LocalDateTime \| null | 进入终态时间 | null |
| data.createdTime | LocalDateTime | 建批时间 | 2026-12-28T10:40:00 |

**响应示例**：

```json
{
  "success": true,
  "code": "OK",
  "message": null,
  "data": {
    "batchId": 11,
    "domain": "example-product",
    "triggerType": "MANUAL",
    "scopeIds": null,
    "nightOnly": false,
    "status": "RUNNING",
    "totalCount": 120,
    "writtenCount": 35,
    "lastError": null,
    "startedTime": "2026-12-28T10:40:05",
    "finishedTime": null,
    "createdTime": "2026-12-28T10:40:00"
  },
  "traceId": "a1b2c3d4e5f67890"
}
```
