# data-sync-example 联调指南

本目录包含两个可独立运行的 Spring Boot 业务服务示例，演示真实接入方式：

- `producer`：商品接口写业务表，在同一事务内经 `ChangePublisher` 登记变更，由 starter 的 relay 投递 Kafka；另提供手动重发与查询进度接口。
- `consumer`：注册 `MirrorDefinition` 订阅商品变更，starter 维护镜像表；只暴露一个查询所有商品信息的接口。

两个示例都不在启动时造演示数据、不轮询等待。示例只连本机 MySQL、Redis、Kafka，不依赖任何外部业务工程。

## 准备

先在仓库根目录安装 starter，并启动本机 MySQL（3306）、Redis（6379）、Kafka（9092）：

```bash
mvn clean install
```

两端数据源账号密码写在各自 `application.yml` 中，示例默认为 `root/123456`，请按本机环境调整（建议在真实环境改用环境变量注入，不要把密码提交到仓库）。库 `example_producer`、`example_consumer` 由 JDBC URL 的 `createDatabaseIfNotExist=true` 自动创建。

### 建表

生产端示例配置了 `bus.schema-update=true`，启动时自动创建缺失的总线表，另需执行商品表脚本：

```bash
mysql -uroot -p example_producer < data-sync-example/producer/src/main/resources/ddl/example_product.sql
```

正式接入默认 `bus.schema-update=false`，需按顺序执行生产端 starter `META-INF/data-sync/` 脚本，见 `producer/README.md`。

消费端库 `example_consumer`：镜像表默认由 starter 按 `schema-update=true` 建表补列，无需额外脚本。若关闭 `schema-update`，自行执行 `data-sync-example/consumer/src/main/resources/ddl/mirror_example_product.sql`。

## 启动顺序

先启动消费者，再启动生产者（消费者等待 topic 创建，不算失败）：

```bash
# 终端 1：消费者，默认端口 9991
mvn -pl data-sync-example/consumer -am spring-boot:run

# 终端 2：生产者，默认端口 9992
mvn -pl data-sync-example/producer -am spring-boot:run
```

## 接口触发的联调场景

以下按业务发生顺序调用，两端响应统一为 `{success, code, message, data, traceId}`，`traceId` 同时写入响应头与日志。

| 场景 | 接口 | 预期 |
|---|---|---|
| 新增商品 | `POST /api/v1/products` | 业务表与 `bus_outbox` 同事务写入，relay 投递后 `status=1, is_deleted=1`，消费端镜像表出现该商品 |
| 修改商品 | `PUT /api/v1/products/{id}` | `aggregate_version` 递增，镜像表更新为新快照 |
| 逻辑删除 | `DELETE /api/v1/products/{id}?tenantId=1` | 业务表 `is_deleted=1`，镜像表按版本置删除标记且保留名称 |
| 事务回滚 | 以已存在主键再次 `POST /api/v1/products`（409） | 业务表与 `bus_outbox` 同事务回滚，不产生 Kafka 消息 |
| 手动重发 | `POST /api/v1/republish`、`GET /api/v1/republish/{batchId}` | 建批并按 `bus.republish.*` 速率/窗口回填 |
| 查询镜像 | `GET /api/v1/products` | 返回镜像表中的所有商品 |

### 快速示例

```bash
# 新增 1001
curl -X POST http://127.0.0.1:9992/api/v1/products -H 'Content-Type: application/json' \
  -d '{"id":1001,"tenantId":1,"name":"无线鼠标","price":89.00,"counter":0}'

# 修改 1001
curl -X PUT http://127.0.0.1:9992/api/v1/products/1001 -H 'Content-Type: application/json' \
  -d '{"id":1001,"tenantId":1,"name":"无线鼠标静音版","price":99.00,"counter":1}'

# 逻辑删除 1001
curl -X DELETE 'http://127.0.0.1:9992/api/v1/products/1001?tenantId=1'

# 查询镜像表中的所有商品
curl 'http://127.0.0.1:9991/api/v1/products'
```

示例接口的 `tenantId` 由请求传入，仅用于本机联调；真实业务服务应从登录上下文获取并校验数据归属。

## 验证 SQL

```sql
-- 生产端：已投递事件
SELECT aggregate_id, aggregate_version, op, status, is_deleted FROM example_producer.bus_outbox ORDER BY id;

-- 生产端：手动重发批次
SELECT id, trigger_type, status, total_count, written_count FROM example_producer.bus_republish_batch;

-- 消费端：镜像表
SELECT product_id, product_name, price, is_deleted, aggregate_version
FROM example_consumer.mirror_example_product ORDER BY product_id;
```

## 常见问题

- **生产者日志提示「仍有未完成投递」**：检查 Kafka 与 Redis 是否可用；relay 依赖 Kafka 投递与 Redisson 分片锁，通知丢失时靠 `bus.publisher.scan-interval-ms` 兜底扫描。
- **消费者一直未追平**：确认先启动消费者、生产端已发布，且两端 topic 与域名一致；`data-sync.consumer.domains.{domain}.enabled` 必须为 `true`。
- **消费端写入失败**：先按指数退避停在本批重试；退避达到上限后逐条写入，仍失败的记录记「总线告警」错误日志并跳过，同批其余消息照常提交位点。幂等由镜像表 `aggregate_version` 版本条件保证，接入方无需处理重复投递；需要补数据时由生产端发起全量重发。

各端更详细的接入代码与配置说明见 `producer/README.md` 与 `consumer/README.md`。
