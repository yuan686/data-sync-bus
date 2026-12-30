# data-sync-example-consumer 接口文档索引

| 项 | 内容 |
|----|------|
| 服务 | `data-sync-example-consumer` |
| 服务职责 | 主数据消费端示例：订阅 Kafka 变更并按版本条件幂等写镜像表，提供按租户分页查询镜像的业务接口 |
| 契约来源 | `data-sync-example/consumer/src/main/java/com/datasync/example/consumer/controller/` 与 `data-sync-example/common/src/main/java/com/datasync/example/common/`（基于当前代码 v1.0.6，2026-12-28） |
| 文档版本 / 更新时间 | v1 / 2026-12-28 |

## 模块文档清单

| 模块 | 文件 | 接口数 | 说明 |
|------|------|-------|------|
| product | [product.md](./product.md) | 1 | 商品镜像分页查询接口 |
| product-detail | [product-detail.md](./product-detail.md) | 1 | 商品详情镜像分页查询接口 |

## 接口总览

| 接口名称 | 请求方式 | 请求地址 | 所属模块 | 用途 |
|---------|---------|---------|---------|------|
| 分页查询商品镜像 | GET | `/api/v1/products` | product | 分页查询当前租户的商品镜像 |
| 分页查询商品详情镜像 | GET | `/api/v1/product-details` | product-detail | 分页查询当前租户的商品详情镜像 |

## 变更记录

| 版本 | 日期 | change-id | 变更点 |
|------|------|-----------|-------|
| v1 | 2026-12-28 | — | 新增认证鉴权、按租户分页查询、补齐服务级七要素接口文档 |
