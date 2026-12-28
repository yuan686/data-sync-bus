# 快速上手（运行示例）

仓库自带一对可独立运行的示例服务：

- `data-sync-example/consumer`（端口 **9991**）：同时消费两个域并幂等写入镜像表；不连 Redis。
- `data-sync-example/producer`（端口 **9992**）：同一进程投递两个域——`example-product` 使用 `PAYLOAD` 模式，`example-product-detail` 使用 `ID` 模式；并提供手动重发接口。

示例只连本机 MySQL、Redis、Kafka，不在启动时造演示数据，也不依赖任何外部业务工程。

## 1. 环境准备

| 组件 | 版本 / 地址 | 说明 |
|---|---|---|
| JDK | 21 | 父 POM 使用 `--release 21` |
| Maven | 3.9+ | 构建与启动示例 |
| MySQL | 8.x，`127.0.0.1:3306` | 示例库 `example_producer`、`example_consumer` 由 JDBC URL 的 `createDatabaseIfNotExist=true` 自动创建 |
| Redis | `127.0.0.1:6379` | 仅生产端完整模式需要（分片锁与广播唤醒） |
| Kafka | `127.0.0.1:9092` | 生产端投递与消费端订阅 |

确认中间件已启动后再继续。示例的生产端配置了 `bus.schema-update=true`，启动时会自动创建缺失的总线表；消费端默认 `schema-update=true`，会按 `MirrorDefinition.ddl` 自动创建镜像表。

## 2. 安装 Starter 到本地仓库

```bash
mvn clean install "-Dmaven.test.skip=true"
```

> PowerShell 中请保留 `"-Dmaven.test.skip=true"` 的引号，避免参数被拆分。

## 3. 注入环境变量

示例 `application.yml` 通过环境变量注入凭据，仓库中不保存明文密码与令牌：

| 环境变量 | 用途 | 必填 |
|---|---|---|
| `DB_PASSWORD` | MySQL 密码 | 是 |
| `DB_USERNAME` | MySQL 账号，默认 `root` | 否 |
| `EXAMPLE_AUTH_TOKEN` | 示例 Bearer 令牌；未配置时示例服务拒绝所有请求 | 是 |
| `EXAMPLE_AUTH_TENANT_ID` | 令牌对应的租户 ID | 是 |

**Bash：**

```bash
export DB_PASSWORD='<本机 MySQL 密码>'
export EXAMPLE_AUTH_TOKEN='<自定义联调令牌>'
export EXAMPLE_AUTH_TENANT_ID=1
```

**PowerShell：**

```powershell
$env:DB_PASSWORD = '<本机 MySQL 密码>'
$env:EXAMPLE_AUTH_TOKEN = '<自定义联调令牌>'
$env:EXAMPLE_AUTH_TENANT_ID = '1'
```

## 4. 创建示例业务表

示例业务表脚本位于 `data-sync-example/producer/src/main/resources/ddl/`，不会自动创建：

```bash
mysql -uroot -p"$DB_PASSWORD" example_producer < data-sync-example/producer/src/main/resources/ddl/example_product.sql
mysql -uroot -p"$DB_PASSWORD" example_producer < data-sync-example/producer/src/main/resources/ddl/example_product_detail.sql
```

## 5. 启动服务

先在**终端 1**启动消费者，再在**终端 2**启动生产者（消费者发现 topic 尚未创建时会周期打印「topic 尚未就绪，等待创建」，不算失败）：

```bash
# 终端 1：消费者，端口 9991
mvn -pl data-sync-example/consumer -am spring-boot:run

# 终端 2：生产者，端口 9992
mvn -pl data-sync-example/producer -am spring-boot:run
```

也可以先打包后运行可执行 jar（示例模块生成了 `-exec.jar`）：

```bash
mvn -pl data-sync-example/producer,data-sync-example/consumer -am package "-Dmaven.test.skip=true"
java -jar data-sync-example/consumer/target/data-sync-example-consumer-1.0.4-exec.jar
java -jar data-sync-example/producer/target/data-sync-example-producer-1.0.4-exec.jar
```

## 6. 调用接口联调

所有示例接口都要求 `Authorization: Bearer $EXAMPLE_AUTH_TOKEN`，租户身份由服务端从认证上下文解析，不接受请求参数或请求体中的 `tenantId`。响应统一为 `{success, code, message, data, traceId}`，`traceId` 同时写入响应头与日志。

```bash
AUTH="-H Authorization:Bearer:$EXAMPLE_AUTH_TOKEN"

# 新增商品（PAYLOAD：业务表与完整快照同事务写入 outbox）
curl -X POST http://127.0.0.1:9992/api/v1/products "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":1001,"name":"无线鼠标","price":89.00,"counter":0}'

# 修改商品（aggregate_version 递增，镜像更新）
curl -X PUT http://127.0.0.1:9992/api/v1/products/1001 "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":1001,"name":"无线鼠标静音版","price":99.00,"counter":1}'

# 新增商品详情（ID：outbox 只登记主键，relay 回查完整快照后投递）
curl -X POST http://127.0.0.1:9992/api/v1/product-details "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":2001,"productId":1001,"title":"无线鼠标详情","content":"静音微动，续航 12 个月。"}'

# 逻辑删除商品（删除事件 payload 为空对象；镜像保留业务列，is_deleted 置 1）
curl -X DELETE http://127.0.0.1:9992/api/v1/products/1001 "$AUTH"

# 手动重发：不传 domain/domains 时重发当前租户的全部已配置域
curl -X POST http://127.0.0.1:9992/api/v1/republish "$AUTH" -H 'Content-Type: application/json' -d '{}'

# 只重发指定域
curl -X POST http://127.0.0.1:9992/api/v1/republish "$AUTH" -H 'Content-Type: application/json' \
  -d '{"domains":["example-product","example-product-detail"]}'

# 查询重发批次进度
curl "http://127.0.0.1:9992/api/v1/republish/<batchId>?domain=example-product" "$AUTH"

# 分页查询消费端镜像表
curl "http://127.0.0.1:9991/api/v1/products?pageNo=1&pageSize=20" "$AUTH"
curl "http://127.0.0.1:9991/api/v1/product-details?pageNo=1&pageSize=20" "$AUTH"
```

预期结果：

| 场景 | 预期 |
|---|---|
| 新增 / 修改商品 | `bus_outbox` 出现记录并投递成功（`status=1`、`is_deleted=1`）；消费端 `mirror_example_product` 出现 / 更新为最新快照 |
| 逻辑删除商品 | 业务表 `is_deleted=1`；镜像表按版本置 `is_deleted=1` 且保留名称等业务列 |
| 新增 / 修改详情 | outbox 投递前 `payload_json={}`、`schema_version=3`；relay 回查后 Kafka 与镜像表都是完整详情 |
| 事务回滚 | 以已存在主键再次 `POST /api/v1/products` 返回 `409`；业务表与 `bus_outbox` 同事务回滚，不产生 Kafka 消息 |
| 手动重发 | 批次状态随 `bus.republish.*` 速率、窗口与背压推进；进度可见 `written_count` |

## 7. 验证数据

```sql
-- 生产端：已投递事件（两种模式投递到 Kafka 的都是完整快照；详情域在 relay 回查前 payload_json 为 {}）
SELECT domain, aggregate_id, aggregate_version, op, source, schema_version, payload_json, status, is_deleted
FROM example_producer.bus_outbox ORDER BY id;

-- 生产端：聚合版本计数
SELECT domain, aggregate_id, version FROM example_producer.bus_aggregate_version ORDER BY domain, aggregate_id;

-- 生产端：手动重发批次
SELECT id, domain, trigger_type, status, total_count, written_count, fail_count, night_only
FROM example_producer.bus_republish_batch ORDER BY id;

-- 消费端：镜像表（两种投递模式最终都是完整业务列）
SELECT product_id, product_name, price, is_deleted, aggregate_version, synced_time
FROM example_consumer.mirror_example_product ORDER BY product_id;

SELECT detail_id, product_id, title, content, is_deleted, aggregate_version, synced_time
FROM example_consumer.mirror_example_product_detail ORDER BY detail_id;
```

如果安装并启动 Kafka 时启用了自动建 topic，也可以用 `kafka-console-consumer.sh --topic bus.v1.example-product --from-beginning --property print.key=true --property key.separator=:` 查看消息体（key 为 `aggregateId`）。

## 8. 运行测试

单元测试使用 JUnit 5 + Mockito + AssertJ；部分测试依赖本机 MySQL，`ConsumerRetryResumeKafkaExampleTest` 需要本机 Kafka。

```bash
# 运行某个模块的测试（按测试类）
mvn -pl data-sync-producer-spring-boot-starter -am test "-Dmaven.test.skip=false" \
  "-Dtest=OutboxWriterTest,RelayWorkerTest" "-Dsurefire.failIfNoSpecifiedTests=false"

mvn -pl data-sync-consumer-spring-boot-starter -am test "-Dmaven.test.skip=false" \
  "-Dtest=ConsumerWorkerTest,CatchUpTrackerTest" "-Dsurefire.failIfNoSpecifiedTests=false"
```

- 依赖 MySQL 的测试（如 `JdbcChangeWriterTest`、`ProducerSchemaInitializerMysqlTest`、`NotificationFlowExampleTest`）通过 `DSB_TEST_JDBC_USER` / `DSB_TEST_JDBC_PASSWORD` 设置账号，默认连接本机 MySQL。
- Kafka 测试默认连接 `127.0.0.1:9092`，可通过系统属性或环境变量 `DSB_TEST_KAFKA_BOOTSTRAP_SERVERS` 覆盖；每次创建带随机后缀的独立 topic 与消费组，不删除共享集群上的 topic。
- 更多构建与测试说明见[构建、测试与贡献](/guide/contributing)。

## 9. 常见启动问题

| 现象 | 原因与处理 |
|---|---|
| 启动生产者报「开启 relay 必须提供 RedissonClient，或配置 spring.data.redis」 | 完整模式需要 Redis；确认 `spring.data.redis.host/port` 可连，或自行提供 `RedissonClient` Bean；或改为只写 outbox 模式 `bus.outbox.enabled=true` |
| 启动报 `bus.domain 与 bus.domains 不能同时配置` / `必须配置 bus.domain 或 bus.domains` | 开启任一模式后必须二选一配置；多域用 `bus.domains` |
| 启动报 `lease-ms ... 必须不小于 delivery.timeout.ms ... + 5000` | 调大 `bus.publisher.lease-ms` 或保持 Kafka `delivery.timeout.ms` 默认 30000；同时满足 `renew-interval-ms < renew-stale-ms < lease-ms` |
| 启动报 `数据域 xxx 没有对应的 DataDomain` | 完整模式下 `bus.domain(s)` 中每个域都要有一个 `DataDomain`（或 `TenantDataDomain` 子类）Bean，且 `domain()` 返回值与配置一致 |
| 消费端日志提示「topic 尚未就绪，等待创建」 | 正常等待，先启动生产者创建 topic 即可；确认两端域名、topic 名称一致且 Kafka 可连 |
| 示例接口返回 401 | 未设置或填错 `EXAMPLE_AUTH_TOKEN`，请重新注入环境变量并重启服务 |
| 示例报数据库连接失败 | 检查 `DB_PASSWORD` / `DB_USERNAME` 与 MySQL 是否在 3306 端口可用 |

更多排查见[常见问题 FAQ](/guide/faq)与[部署与运维](/guide/operations)。
