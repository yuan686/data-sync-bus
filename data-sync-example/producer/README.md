# 生产者示例

可运行的生产者业务服务，只包含生产端。同一进程同时演示两种投递：

- `example-product`：商品主数据，PAYLOAD 模式，事务内把完整快照写入 outbox。
- `example-product-detail`：商品详情，内容字段较大，ID 模式在事务内只登记主键；提交后由 producer-starter 回调该域 `loadSnapshot`，再把完整快照投到 Kafka。

启动时只启动服务，不写演示数据。业务接口在 Service 的同一事务内写业务表并登记总线变更，由 starter 的 relay 投递 Kafka。另提供手动重发与查询发送进度的接口。

代码位置：

- 启动类：`src/main/java/com/datasync/example/producer/ExampleProducerApplication.java`
- 数据同步接入：`src/main/java/com/datasync/example/producer/bus/`
  - 商品快照与域标识：`ExampleProduct.java`（PAYLOAD）
  - 详情快照与域标识：`ExampleProductDetail.java`（ID）
  - 数据域定义：`ExampleProductDomain.java`、`ExampleProductDetailDomain.java`
  - 手动重发：`RepublishController.java`、`ManualRepublishService.java`、`RepublishCommand.java`
- 持久化模型与 Mapper：`entity/`、`mapper/`、`src/main/resources/mapper/`（Mapper 同时提供 `TenantSnapshotReader` 四条查询）
- 业务层：`service/ProductService.java`、`service/ProductDetailService.java`
- 接入层：`controller/ProductController.java`、`controller/ProductDetailController.java`
- 统一响应与异常：`data-sync-example/common/` 与 `common/StarterExceptionHandler.java`
- 配置：`src/main/resources/application.yml`
- 业务表：`src/main/resources/ddl/example_product.sql`、`ddl/example_product_detail.sql`

## 准备

先在仓库根目录安装 starter：

```bash
mvn clean install "-Dmaven.test.skip=true"
```

本机准备 MySQL（3306）、Redis（6379）、Kafka（9092），地址均为 `127.0.0.1`。本示例数据源库只用 `example_producer`，连接密码由环境变量 `DB_PASSWORD` 注入（账号可用 `DB_USERNAME` 覆盖，默认 `root`）；`EXAMPLE_AUTH_TOKEN` 与 `EXAMPLE_AUTH_TENANT_ID` 注入示例鉴权令牌与租户身份。先启动消费者，再启动本示例。

## 依赖与配置

```xml
<dependency>
    <groupId>io.github.yuan686</groupId>
    <artifactId>data-sync-producer-spring-boot-starter</artifactId>
    <version>1.0.4</version>
</dependency>
```

同时提供业务数据源、MyBatis-Plus、`spring.data.redis` 与 Web/Validation。starter 在缺少 `RedissonClient` 时按 `spring.data.redis` 自动创建，已有 Bean 则复用。

见 `src/main/resources/application.yml`：

- `bus.enabled=true`、`bus.domains` 列出 `example-product` 与 `example-product-detail`
- `bus.domain-payload-modes.example-product=PAYLOAD`、`example-product-detail=ID`
- `bus.schema-update=true`：启动时自动建缺失的总线表；正式接入默认 `false`，按 `META-INF/data-sync/README.md` 执行脚本
- `bus.kafka.bootstrap-servers` 指向 Kafka、数据源与 Redis 地址
- `logging.pattern.console` 打印 `traceId`

## 要写的代码

1. 用 `DomainKey` 定义域，下发快照与持久化实体分开，禁止直接下发 ORM 实体。
2. 租户级数据：域类继承 `TenantDataDomain`，Mapper 继承 `TenantSnapshotReader` 并写四条查询；`selectSnapshots` 必须能读到已逻辑删除的行。PAYLOAD 域由 starter 在事务内调用；ID 域的 `selectSnapshots` 仍要提供，供回填分页和提交后的 relay 回查使用。
3. 业务写方法标注 `@Transactional(rollbackFor = Exception.class)`，先写业务表，再在同一事务内调用 `ChangePublisher.publish` 或 `delete`。PAYLOAD 见 `ProductService`；ID 见 `ProductDetailService`，starter 只登记主键。
4. 手动重发从 `DomainRegistry.republishService(domain)` 建批、查进度，见 `RepublishController`。请求体可带 `domains` 一次为多个域建批；只传 `domain` 时仍只重发该域；两者都不传时重发当前已配置的全部域。

## 业务接口

响应统一为 `{success, code, message, data, traceId}`，`traceId` 在响应体、响应头与日志中一致。所有接口均需 `Authorization: Bearer $EXAMPLE_AUTH_TOKEN`，租户从认证上下文取得，请求参数与请求体不接受 `tenantId`。

| 方法与路径 | 说明 |
|---|---|
| `POST /api/v1/products` | 新增商品（CREATE），PAYLOAD 同事务写业务表并发布完整快照 |
| `PUT /api/v1/products/{id}` | 修改商品（UPDATE），校验路径主键与请求主键一致及租户归属 |
| `DELETE /api/v1/products/{id}` | 逻辑删除并发布 DELETE |
| `GET /api/v1/products/{id}` | 查询单个商品 |
| `GET /api/v1/products?pageNo=&pageSize=` | 分页查询商品（pageSize 上限 200） |
| `POST /api/v1/product-details` | 新增商品详情（CREATE），ID 模式同事务只登记主键 |
| `PUT /api/v1/product-details/{id}` | 修改商品详情（UPDATE） |
| `DELETE /api/v1/product-details/{id}` | 逻辑删除详情并发布 DELETE |
| `GET /api/v1/product-details/{id}` | 查询单个详情 |
| `GET /api/v1/product-details?pageNo=&pageSize=` | 分页查询详情（pageSize 上限 200） |
| `POST /api/v1/republish` | 按租户手动建重发批次。`domains` 可一次传入多个域；只传 `domain` 时重发该域；都不传时重发全部已配置域。响应 `data` 为批次列表 |
| `GET /api/v1/republish/{batchId}?domain=` | 查询重发批次进度；省略 `domain` 时在已配置域中查找该批次 |

示例调用：

```bash
AUTH="-H Authorization:Bearer:$EXAMPLE_AUTH_TOKEN"

curl -X POST http://127.0.0.1:9992/api/v1/products "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":1001,"name":"无线鼠标","price":89.00,"counter":0}'

curl -X PUT http://127.0.0.1:9992/api/v1/products/1001 "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":1001,"name":"无线鼠标静音版","price":99.00,"counter":1}'

curl -X POST http://127.0.0.1:9992/api/v1/product-details "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":2001,"productId":1001,"title":"无线鼠标详情","content":"静音微动，续航 12 个月。"}'

curl -X POST http://127.0.0.1:9992/api/v1/republish "$AUTH" -H 'Content-Type: application/json' -d '{}'

curl -X POST http://127.0.0.1:9992/api/v1/republish "$AUTH" -H 'Content-Type: application/json' \
  -d '{"domains":["example-product","example-product-detail"]}'
```

租户身份由认证上下文提供；真实服务应接入登录认证与数据归属校验。

## 如何启动

先启动消费者，再在仓库根目录执行（默认端口 9992）：

```bash
mvn -pl data-sync-example/producer -am spring-boot:run
```

## 如何确认接入成功

1. 调用 `POST /api/v1/products` 返回 `success=true`；`example_producer.example_product` 出现对应商品。
2. 提交成功后 `bus_outbox` 出现该事件；PAYLOAD 域 `payload_json` 为完整快照，`schema_version=2`。relay 投递成功时 `status=1` 且 `is_deleted=1`。
3. 商品 Kafka topic 为 `bus.v1.example-product`。
4. 调用 `POST /api/v1/product-details` 后，对应 outbox 行在投递前 `payload_json={}`，`schema_version=3`；relay 回查后投递到 `bus.v1.example-product-detail` 的消息带完整详情。
5. 以已存在主键再次 `POST` 返回 409；业务表与 `bus_outbox` 同事务回滚，不会产生 Kafka 消息。
6. 若消费者已启动，其 `mirror_example_product` 与 `mirror_example_product_detail` 都应出现完整业务列；删除行 `is_deleted=1`。
