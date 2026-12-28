# data-sync-example-producer — product-detail 接口文档

| 项 | 内容 |
|----|------|
| 服务 | `data-sync-example-producer` |
| 模块 | `product-detail` |
| 接口范围 | 对外接口 |
| 契约来源 | `data-sync-example/producer/src/main/java/com/datasync/example/producer/controller/ProductDetailController.java`（基于当前代码 v1.0.4，2026-12-28） |
| 文档版本 / 更新时间 | v1 / 2026-12-28 |
| 变更记录 | v1：按认证上下文提供租户身份、移除请求中的 `tenantId`、统一分页参数 |

## 一、通用约定

### 1.1 服务地址与鉴权

| 项 | 内容 |
|----|------|
| 联调环境地址 | `http://127.0.0.1:9992` |
| 生产环境地址 | 未定 |
| 路径前缀 | `/api/v1/product-details` |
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
| data | object \| null | 业务数据，失败时为 `null` |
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
  "code": "UNAUTHORIZED",
  "message": "认证失败或令牌无效",
  "data": null,
  "traceId": "a1b2c3d4e5f67890"
}
```

### 1.3 错误码与状态码

| code | HTTP 状态码 | 触发条件 | 处理建议 |
|------|-------------|---------|---------|
| UNAUTHORIZED | 401 | 未配置认证凭据或 Bearer 令牌无效 | 检查环境变量与请求头 |
| INVALID_ARGUMENT | 400 | 参数校验失败、路径主键与请求主键不一致 | 修正请求参数 |
| NOT_FOUND | 404 | 商品详情不存在或不属于当前租户 | 核对主键与认证租户 |
| CONFLICT | 409 | 主键重复或违反唯一约束 | 更换主键或检查已有数据 |
| BUSINESS_ERROR | 400 | Starter 抛出业务异常 | 按 message 排查业务规则 |
| INTERNAL_ERROR | 500 | 未预期异常 | 按 traceId 查服务端日志 |

### 1.4 分页与排序

| 入参 | 类型 | 必填 | 默认值 | 说明 |
|------|------|------|-------|------|
| pageNo | integer | 否 | 1 | 页码，从 1 开始，范围 1~100000 |
| pageSize | integer | 否 | 20 | 每页条数，范围 1~200 |

出参：`PageVO<ProductDetailVO>`，含 `total`（long）、`pageNo`（int）、`pageSize`（int）、`list`（ProductDetailVO 数组）。排序固定按详情主键 `id` 升序。

## 二、接口清单

| 接口名称 | 请求方式 | 请求地址 | 用途 |
|---------|---------|---------|------|
| 新增商品详情 | POST | `/api/v1/product-details` | 新增详情并同事务登记主键 |
| 修改商品详情 | PUT | `/api/v1/product-details/{id}` | 修改详情并同事务登记主键 |
| 逻辑删除商品详情 | DELETE | `/api/v1/product-details/{id}` | 逻辑删除详情并发布 DELETE 变更 |
| 查询单个商品详情 | GET | `/api/v1/product-details/{id}` | 按主键查询当前租户的详情 |
| 分页查询商品详情 | GET | `/api/v1/product-details` | 分页查询当前租户的详情 |

## 三、接口详情

### 3.1 新增商品详情

**请求方式**：POST

**请求地址**：`/api/v1/product-details`

**请求字段**：

| 字段 | 类型 | 必填 | 说明 | 示例 |
|------|------|------|------|------|
| id | Long | 是 | 详情主键 | 2001 |
| productId | Long | 是 | 所属商品主键 | 1001 |
| title | String | 是 | 详情标题，非空 | 无线鼠标详情 |
| content | String | 是 | 详情正文，非空，最长 20000 字符 | 静音微动，续航 12 个月。 |

**请求示例**：

```bash
curl -X POST http://127.0.0.1:9992/api/v1/product-details \
  -H 'Authorization: Bearer <EXAMPLE_AUTH_TOKEN>' -H 'Content-Type: application/json' \
  -d '{"id":2001,"productId":1001,"title":"无线鼠标详情","content":"静音微动，续航 12 个月。"}'
```

**响应字段**：

| 字段 | 类型 | 说明 | 示例 |
|------|------|------|------|
| success | boolean | 请求是否成功 | true |
| code | string | 业务码 | OK |
| message | string \| null | 失败说明 | null |
| traceId | string | 链路标识 | a1b2c3d4e5f67890 |
| data.id | Long | 详情主键 | 2001 |
| data.tenantId | Long | 认证租户 ID | 1 |
| data.productId | Long | 所属商品主键 | 1001 |
| data.title | String | 详情标题 | 无线鼠标详情 |
| data.content | String | 详情正文 | 静音微动，续航 12 个月。 |
| data.changedAt | LocalDateTime | 业务修改时间 | 2026-12-28T10:32:00 |
| data.isDeleted | Integer | 逻辑删除标记 | 0 |

**响应示例**：

```json
{
  "success": true,
  "code": "OK",
  "message": null,
  "data": {
    "id": 2001,
    "tenantId": 1,
    "productId": 1001,
    "title": "无线鼠标详情",
    "content": "静音微动，续航 12 个月。",
    "changedAt": "2026-12-28T10:32:00",
    "isDeleted": 0
  },
  "traceId": "a1b2c3d4e5f67890"
}
```

### 3.2 修改商品详情

**请求方式**：PUT

**请求地址**：`/api/v1/product-details/{id}`

**请求字段**：

| 字段 | 类型 | 必填 | 说明 | 示例 |
|------|------|------|------|------|
| id | long（路径） | 是 | 详情主键，必须与请求体 id 一致 | 2001 |
| id | Long（请求体） | 是 | 详情主键 | 2001 |
| productId | Long | 是 | 所属商品主键 | 1001 |
| title | String | 是 | 详情标题，非空 | 无线鼠标详情（新版） |
| content | String | 是 | 详情正文，非空，最长 20000 字符 | 静音微动，续航 18 个月。 |

**请求示例**：

```bash
curl -X PUT http://127.0.0.1:9992/api/v1/product-details/2001 \
  -H 'Authorization: Bearer <EXAMPLE_AUTH_TOKEN>' -H 'Content-Type: application/json' \
  -d '{"id":2001,"productId":1001,"title":"无线鼠标详情（新版）","content":"静音微动，续航 18 个月。"}'
```

**响应字段**：

| 字段 | 类型 | 说明 | 示例 |
|------|------|------|------|
| success | boolean | 请求是否成功 | true |
| code | string | 业务码 | OK |
| message | string \| null | 失败说明 | null |
| traceId | string | 链路标识 | a1b2c3d4e5f67890 |
| data.id | Long | 详情主键 | 2001 |
| data.tenantId | Long | 认证租户 ID | 1 |
| data.productId | Long | 所属商品主键 | 1001 |
| data.title | String | 详情标题 | 无线鼠标详情（新版） |
| data.content | String | 详情正文 | 静音微动，续航 18 个月。 |
| data.changedAt | LocalDateTime | 业务修改时间 | 2026-12-28T10:33:00 |
| data.isDeleted | Integer | 逻辑删除标记 | 0 |

**响应示例**：

```json
{
  "success": true,
  "code": "OK",
  "message": null,
  "data": {
    "id": 2001,
    "tenantId": 1,
    "productId": 1001,
    "title": "无线鼠标详情（新版）",
    "content": "静音微动，续航 18 个月。",
    "changedAt": "2026-12-28T10:33:00",
    "isDeleted": 0
  },
  "traceId": "a1b2c3d4e5f67890"
}
```

### 3.3 逻辑删除商品详情

**请求方式**：DELETE

**请求地址**：`/api/v1/product-details/{id}`

**请求字段**：

| 字段 | 类型 | 必填 | 说明 | 示例 |
|------|------|------|------|------|
| id | long（路径） | 是 | 详情主键 | 2001 |

**请求示例**：

```bash
curl -X DELETE http://127.0.0.1:9992/api/v1/product-details/2001 \
  -H 'Authorization: Bearer <EXAMPLE_AUTH_TOKEN>'
```

**响应字段**：

| 字段 | 类型 | 说明 | 示例 |
|------|------|------|------|
| success | boolean | 请求是否成功 | true |
| code | string | 业务码 | OK |
| message | string \| null | 失败说明 | null |
| data | null | 无业务数据 | null |
| traceId | string | 链路标识 | a1b2c3d4e5f67890 |

**响应示例**：

```json
{
  "success": true,
  "code": "OK",
  "message": null,
  "data": null,
  "traceId": "a1b2c3d4e5f67890"
}
```

### 3.4 查询单个商品详情

**请求方式**：GET

**请求地址**：`/api/v1/product-details/{id}`

**请求字段**：

| 字段 | 类型 | 必填 | 说明 | 示例 |
|------|------|------|------|------|
| id | long（路径） | 是 | 详情主键 | 2001 |

**请求示例**：

```bash
curl http://127.0.0.1:9992/api/v1/product-details/2001 \
  -H 'Authorization: Bearer <EXAMPLE_AUTH_TOKEN>'
```

**响应字段**：

| 字段 | 类型 | 说明 | 示例 |
|------|------|------|------|
| success | boolean | 请求是否成功 | true |
| code | string | 业务码 | OK |
| message | string \| null | 失败说明 | null |
| traceId | string | 链路标识 | a1b2c3d4e5f67890 |
| data.id | Long | 详情主键 | 2001 |
| data.tenantId | Long | 认证租户 ID | 1 |
| data.productId | Long | 所属商品主键 | 1001 |
| data.title | String | 详情标题 | 无线鼠标详情 |
| data.content | String | 详情正文 | 静音微动，续航 12 个月。 |
| data.changedAt | LocalDateTime | 业务修改时间 | 2026-12-28T10:32:00 |
| data.isDeleted | Integer | 逻辑删除标记 | 0 |

**响应示例**：

```json
{
  "success": true,
  "code": "OK",
  "message": null,
  "data": {
    "id": 2001,
    "tenantId": 1,
    "productId": 1001,
    "title": "无线鼠标详情",
    "content": "静音微动，续航 12 个月。",
    "changedAt": "2026-12-28T10:32:00",
    "isDeleted": 0
  },
  "traceId": "a1b2c3d4e5f67890"
}
```

### 3.5 分页查询商品详情

**请求方式**：GET

**请求地址**：`/api/v1/product-details`

**请求字段**：

| 字段 | 类型 | 必填 | 说明 | 示例 |
|------|------|------|------|------|
| pageNo | int（查询） | 否 | 页码，默认 1，范围 1~100000 | 1 |
| pageSize | int（查询） | 否 | 每页条数，默认 20，范围 1~200 | 20 |

**请求示例**：

```bash
curl 'http://127.0.0.1:9992/api/v1/product-details?pageNo=1&pageSize=20' \
  -H 'Authorization: Bearer <EXAMPLE_AUTH_TOKEN>'
```

**响应字段**：

| 字段 | 类型 | 说明 | 示例 |
|------|------|------|------|
| success | boolean | 请求是否成功 | true |
| code | string | 业务码 | OK |
| message | string \| null | 失败说明 | null |
| traceId | string | 链路标识 | a1b2c3d4e5f67890 |
| data.total | long | 满足条件的总记录数 | 1 |
| data.pageNo | int | 当前页码 | 1 |
| data.pageSize | int | 每页条数 | 20 |
| data.list | ProductDetailVO[] | 当前页详情列表，字段同 3.4 的 data | 见示例 |

**响应示例**：

```json
{
  "success": true,
  "code": "OK",
  "message": null,
  "data": {
    "total": 1,
    "pageNo": 1,
    "pageSize": 20,
    "list": [
      {
        "id": 2001,
        "tenantId": 1,
        "productId": 1001,
        "title": "无线鼠标详情",
        "content": "静音微动，续航 12 个月。",
        "changedAt": "2026-12-28T10:32:00",
        "isDeleted": 0
      }
    ]
  },
  "traceId": "a1b2c3d4e5f67890"
}
```
