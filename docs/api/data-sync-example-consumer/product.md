# data-sync-example-consumer — product 接口文档

| 项 | 内容 |
|----|------|
| 服务 | `data-sync-example-consumer` |
| 模块 | `product` |
| 接口范围 | 对外接口 |
| 契约来源 | `data-sync-example/consumer/src/main/java/com/datasync/example/consumer/controller/MirrorController.java`（基于当前代码 v1.0.4，2026-12-28） |
| 文档版本 / 更新时间 | v1 / 2026-12-28 |
| 变更记录 | v1：新增认证鉴权、按租户分页查询 |

## 一、通用约定

### 1.1 服务地址与鉴权

| 项 | 内容 |
|----|------|
| 联调环境地址 | `http://127.0.0.1:9991` |
| 生产环境地址 | 未定 |
| 路径前缀 | `/api/v1/products` |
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
| INVALID_ARGUMENT | 400 | 分页参数校验失败 | 修正 `pageNo`、`pageSize` |
| NOT_FOUND | 404 | 资源不存在 | 核对查询条件 |
| CONFLICT | 409 | 数据库约束冲突 | 检查数据状态 |
| BUSINESS_ERROR | 400 | 业务异常 | 按 message 排查 |
| INTERNAL_ERROR | 500 | 未预期异常 | 按 traceId 查服务端日志 |

### 1.4 分页与排序

| 入参 | 类型 | 必填 | 默认值 | 说明 |
|------|------|------|-------|------|
| pageNo | integer | 否 | 1 | 页码，从 1 开始，范围 1~100000 |
| pageSize | integer | 否 | 20 | 每页条数，范围 1~200 |

出参：`PageVO<ProductMirrorVO>`，含 `total`（long）、`pageNo`（int）、`pageSize`（int）、`list`（ProductMirrorVO 数组）。仅返回当前认证租户下 `is_deleted=0` 的镜像行，按 `product_id` 升序。

## 二、接口清单

| 接口名称 | 请求方式 | 请求地址 | 用途 |
|---------|---------|---------|------|
| 分页查询商品镜像 | GET | `/api/v1/products` | 分页查询当前租户的商品镜像 |

## 三、接口详情

### 3.1 分页查询商品镜像

**请求方式**：GET

**请求地址**：`/api/v1/products`

**请求字段**：

| 字段 | 类型 | 必填 | 说明 | 示例 |
|------|------|------|------|------|
| pageNo | int（查询） | 否 | 页码，默认 1，范围 1~100000 | 1 |
| pageSize | int（查询） | 否 | 每页条数，默认 20，范围 1~200 | 20 |

**请求示例**：

```bash
curl 'http://127.0.0.1:9991/api/v1/products?pageNo=1&pageSize=20' \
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
| data.list | ProductMirrorVO[] | 当前页商品镜像列表 | 见示例 |
| data.list[].productId | Long | 商品主键 | 1001 |
| data.list[].tenantId | Long | 认证租户 ID | 1 |
| data.list[].productName | String | 商品名称 | 无线鼠标 |
| data.list[].price | BigDecimal | 售价 | 89.00 |
| data.list[].counter | Integer | 计数 | 0 |
| data.list[].changedAt | LocalDateTime | 业务修改时间 | 2026-12-28T10:30:00 |
| data.list[].isDeleted | Integer | 逻辑删除标记 | 0 |
| data.list[].aggregateVersion | Long | 聚合版本 | 1 |
| data.list[].syncedTime | LocalDateTime | 同步时间 | 2026-12-28T10:30:01 |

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
        "productId": 1001,
        "tenantId": 1,
        "productName": "无线鼠标",
        "price": 89.00,
        "counter": 0,
        "changedAt": "2026-12-28T10:30:00",
        "isDeleted": 0,
        "aggregateVersion": 1,
        "syncedTime": "2026-12-28T10:30:01"
      }
    ]
  },
  "traceId": "a1b2c3d4e5f67890"
}
```
