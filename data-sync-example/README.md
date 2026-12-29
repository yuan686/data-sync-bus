# data-sync-example 联调指南

本目录包含两个可独立运行的 Spring Boot 业务服务示例，演示真实接入方式：

- `producer`：同一进程同时投递两个域。商品走 PAYLOAD，事务内写完整快照；商品详情走 ID，事务内只登记主键，提交后由 starter 回查完整快照再投递。另提供手动重发与查询进度接口。
- `consumer`：两个域都直接用消息快照写镜像。查询接口看到的都是完整业务数据。

> 说明：本示例只演示**数据同步**（镜像表）路径。项目同时支持**消息通知**：不写镜像表，用 `ChangeHandler` 接收变更后由接入方判断并调用自己的通知渠道；需要框架承担事务防重与外部发送调度时，使用可选的可靠通知 Starter（`NotificationHandler` + `NotificationSender`）。完整文档见 https://yuan686.github.io/data-sync-bus/ ，本示例不包含通知渠道实现。

两个示例都不在启动时造演示数据、不轮询等待。示例只连本机 MySQL、Redis、Kafka，不依赖任何外部业务工程。

两端的数据同步接入代码各自放在 `bus` 包：生产者是快照、数据域与手动重发；消费者是快照、镜像表定义与镜像表 DDL。商品/详情的业务 CRUD 和镜像查询仍留在各自业务包中。

## 准备

先在仓库根目录安装 starter，并启动本机 MySQL（3306）、Redis（6379）、Kafka（9092）：

```bash
mvn clean install "-Dmaven.test.skip=true"
```

两端的数据源密码与示例鉴权凭据全部由环境变量注入，不写入仓库：

| 环境变量 | 用途 |
|---|---|
| `DB_PASSWORD` | MySQL 连接密码（必填） |
| `DB_USERNAME` | MySQL 连接账号，默认 `root` |
| `EXAMPLE_AUTH_TOKEN` | 示例 Bearer 令牌，未配置时服务拒绝所有请求 |
| `EXAMPLE_AUTH_TENANT_ID` | 令牌对应的租户 ID，服务端据此校验数据归属 |

```bash
export DB_PASSWORD='<本机 MySQL 密码>'
export EXAMPLE_AUTH_TOKEN='<自定义联调令牌>'
export EXAMPLE_AUTH_TENANT_ID=1
```

库 `example_producer`、`example_consumer` 由 JDBC URL 的 `createDatabaseIfNotExist=true` 自动创建。

### 建表

生产端示例配置了 `bus.schema-update=true`，启动时自动创建缺失的总线表，另需执行业务表脚本：

```bash
mysql -uroot -p example_producer < data-sync-example/producer/src/main/resources/ddl/example_product.sql
mysql -uroot -p example_producer < data-sync-example/producer/src/main/resources/ddl/example_product_detail.sql
```

正式接入默认 `bus.schema-update=false`，需按顺序执行生产端 starter `META-INF/data-sync/` 脚本，见 `producer/README.md`。

消费端库 `example_consumer`：镜像表默认由 starter 按 `schema-update=true` 建表补列，无需额外脚本。若关闭 `schema-update`，自行执行 `data-sync-example/consumer/src/main/resources/bus/` 下对应脚本。

## 启动顺序

先启动消费者，再启动生产者（消费者等待 topic 创建，不算失败）：

```bash
# 终端 1：消费者，默认端口 9991
mvn -pl data-sync-example/consumer -am spring-boot:run

# 终端 2：生产者，默认端口 9992
mvn -pl data-sync-example/producer -am spring-boot:run
```

详情域是 ID 模式，完整快照由生产端 starter 在投递前回查。

## 接口触发的联调场景

以下按业务发生顺序调用。所有接口均要求 `Authorization: Bearer $EXAMPLE_AUTH_TOKEN`；租户身份由服务端从 `EXAMPLE_AUTH_TENANT_ID` 解析，不接受请求参数或请求体中的 `tenantId`。两端响应统一为 `{success, code, message, data, traceId}`，`traceId` 同时写入响应头与日志。

| 场景 | 接口 | 预期 |
|---|---|---|
| 新增商品 | `POST /api/v1/products` | PAYLOAD：业务表与完整快照同事务写入 outbox，消费端镜像表出现该商品 |
| 修改商品 | `PUT /api/v1/products/{id}` | `aggregate_version` 递增，镜像表更新为新快照 |
| 逻辑删除商品 | `DELETE /api/v1/products/{id}` | 业务表 `is_deleted=1`，镜像表按版本置删除标记且保留名称 |
| 新增详情 | `POST /api/v1/product-details` | ID：outbox `payload_json={}`；relay 回查后 Kafka 与镜像表都是完整详情 |
| 修改详情 | `PUT /api/v1/product-details/{id}` | relay 再次回查完整行，镜像表更新为新详情 |
| 逻辑删除详情 | `DELETE /api/v1/product-details/{id}` | DELETE 不回查；镜像表按版本置删除标记 |
| 事务回滚 | 以已存在主键再次 `POST /api/v1/products`（409） | 业务表与 `bus_outbox` 同事务回滚，不产生 Kafka 消息 |
| 手动重发 | `POST /api/v1/republish`、`GET /api/v1/republish/{batchId}` | 可按 `domains` 一次为多个域建批；都不传 `domain`/`domains` 时重发全部已配置域 |
| 查询镜像 | `GET /api/v1/products?pageNo=1&pageSize=20`、`GET /api/v1/product-details?pageNo=1&pageSize=20` | 按当前租户分页返回镜像表中的完整商品或详情 |

### 快速示例

```bash
AUTH="-H Authorization:Bearer:$EXAMPLE_AUTH_TOKEN"

# 新增商品 1001（PAYLOAD）
curl -X POST http://127.0.0.1:9992/api/v1/products "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":1001,"name":"无线鼠标","price":89.00,"counter":0}'

# 修改商品 1001
curl -X PUT http://127.0.0.1:9992/api/v1/products/1001 "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":1001,"name":"无线鼠标静音版","price":99.00,"counter":1}'

# 新增详情 2001（ID 模式，提交后由 starter 回查完整快照）
curl -X POST http://127.0.0.1:9992/api/v1/product-details "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":2001,"productId":1001,"title":"无线鼠标详情","content":"静音微动，续航 12 个月。"}'

# 逻辑删除商品 1001
curl -X DELETE http://127.0.0.1:9992/api/v1/products/1001 "$AUTH"

# 分页查询镜像表
curl "http://127.0.0.1:9991/api/v1/products?pageNo=1&pageSize=20" "$AUTH"
curl "http://127.0.0.1:9991/api/v1/product-details?pageNo=1&pageSize=20" "$AUTH"
```

未提供或提供错误的 Bearer 令牌时返回 `401 UNAUTHORIZED`。生产环境应替换为真实登录认证与权限体系，并仍由认证上下文提供租户身份。

## 验证 SQL

```sql
-- 生产端：已投递事件。商品域 payload 为完整快照；详情域在 relay 回查前为 {}
SELECT domain, aggregate_id, aggregate_version, op, schema_version, payload_json, status, is_deleted
FROM example_producer.bus_outbox ORDER BY id;

-- 生产端：手动重发批次
SELECT id, domain, trigger_type, status, total_count, written_count FROM example_producer.bus_republish_batch;

-- 消费端：镜像表，两种模式最终都是完整业务列
SELECT product_id, product_name, price, is_deleted, aggregate_version
FROM example_consumer.mirror_example_product ORDER BY product_id;

SELECT detail_id, product_id, title, content, is_deleted, aggregate_version
FROM example_consumer.mirror_example_product_detail ORDER BY detail_id;
```

## 常见问题

- **生产者日志提示「仍有未完成投递」**：检查 Kafka 与 Redis 是否可用；relay 依赖 Kafka 投递与 Redisson 分片锁，通知丢失时靠 `bus.publisher.scan-interval-ms` 兜底扫描。
- **消费者一直未追平**：确认先启动消费者、生产端已发布，且两端 topic、域名一致；`data-sync.consumer.domains.{domain}.enabled` 必须为 `true`。
- **详情没有同步**：查看生产端 relay 是否回查到详情行；回查失败会重试，不会把空 payload 投到 Kafka。
- **消费端写入失败**：整批解析/写入失败时按指数退避重试；单条失败达到 `max-attempts` 后暂停该分区（不会跳过），修复数据库或数据根因后通过 `DataSyncConsumers.resume(domain)` 恢复。幂等由镜像表 `aggregate_version` 版本条件保证，接入方无需处理重复投递；需要补数据时由生产端发起全量重发。

各端更详细的接入代码与配置说明见 `producer/README.md` 与 `consumer/README.md`。
