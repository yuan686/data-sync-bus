# data-sync-example-producer 接口文档索引

| 项 | 内容 |
|----|------|
| 服务 | `data-sync-example-producer` |
| 服务职责 | 主数据生产端示例：事务内登记业务变更到 outbox，并提供商品、商品详情与手动重发业务接口 |
| 契约来源 | 本仓库 `data-sync-example/producer/src/main/java/com/datasync/example/producer/controller/` 与 `data-sync-example/common/src/main/java/com/datasync/example/common/`（基于当前代码 v1.0.3，2026-12-28） |
| 文档版本 / 更新时间 | v1 / 2026-12-28 |

## 模块文档清单

| 模块 | 文件 | 接口数 | 说明 |
|------|------|-------|------|
| product | [product.md](./product.md) | 5 | 商品业务接口（PAYLOAD 模式） |
| product-detail | [product-detail.md](./product-detail.md) | 5 | 商品详情业务接口（ID 模式） |
| republish | [republish.md](./republish.md) | 2 | 手动重发建批与进度查询接口 |

## 接口总览

| 接口名称 | 请求方式 | 请求地址 | 所属模块 | 用途 |
|---------|---------|---------|---------|------|
| 新增商品 | POST | `/api/v1/products` | product | 新增商品并同事务登记总线变更 |
| 修改商品 | PUT | `/api/v1/products/{id}` | product | 修改商品并同事务登记总线变更 |
| 逻辑删除商品 | DELETE | `/api/v1/products/{id}` | product | 逻辑删除商品并发布 DELETE 变更 |
| 查询单个商品 | GET | `/api/v1/products/{id}` | product | 按主键查询当前租户的商品 |
| 分页查询商品 | GET | `/api/v1/products` | product | 分页查询当前租户的商品 |
| 新增商品详情 | POST | `/api/v1/product-details` | product-detail | 新增详情并同事务登记主键 |
| 修改商品详情 | PUT | `/api/v1/product-details/{id}` | product-detail | 修改详情并同事务登记主键 |
| 逻辑删除商品详情 | DELETE | `/api/v1/product-details/{id}` | product-detail | 逻辑删除详情并发布 DELETE 变更 |
| 查询单个商品详情 | GET | `/api/v1/product-details/{id}` | product-detail | 按主键查询当前租户的详情 |
| 分页查询商品详情 | GET | `/api/v1/product-details` | product-detail | 分页查询当前租户的详情 |
| 创建手动重发批次 | POST | `/api/v1/republish` | republish | 按数据域创建手动重发批次 |
| 查询重发批次进度 | GET | `/api/v1/republish/{batchId}` | republish | 查询指定批次的进度 |

## 变更记录

| 版本 | 日期 | change-id | 变更点 |
|------|------|-----------|-------|
| v1 | 2026-12-28 | — | 按认证上下文提供租户身份、移除请求中的 `tenantId`、统一分页参数、补齐服务级七要素接口文档 |
