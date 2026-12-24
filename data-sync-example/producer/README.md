# 生产者示例

可运行的生产者业务服务，只包含生产端。数据模型是商品主数据，默认 PAYLOAD 模式。启动时只启动服务，不写演示数据；业务接口在 Service 的同一事务内写业务表并登记总线变更，由 starter 的 relay 投递 Kafka。另提供手动重发与查询发送进度的接口。

代码位置：

- 启动类：`src/main/java/com/datasync/example/producer/ExampleProducerApplication.java`
- 下发快照与域标识：`ExampleProduct.java`
- 数据域定义：`domain/ExampleProductDomain.java`
- 持久化模型与 Mapper：`entity/ProductEntity.java`、`mapper/ProductMapper.java`、`src/main/resources/mapper/ProductMapper.xml`
- 业务层：`service/ProductService.java`
- 接入层：`controller/ProductController.java`、`controller/RepublishController.java`
- 统一响应与异常：`common/`
- 配置：`src/main/resources/application.yml`
- 业务表：`src/main/resources/ddl/example_product.sql`

## 准备

先在仓库根目录安装 starter：

```bash
mvn clean install
```

本机准备 MySQL（3306）、Redis（6379）、Kafka（9092），地址均为 `127.0.0.1`。本示例数据源库只用 `example_producer`，账号密码写在 `application.yml`（默认 `root/123456`），请按本机环境调整。先启动消费者，再启动本示例。

## 依赖与配置

```xml
<dependency>
    <groupId>com.datasync</groupId>
    <artifactId>data-sync-producer-spring-boot-starter</artifactId>
    <version>1.0.0</version>
</dependency>
```

同时提供业务数据源、MyBatis-Plus、`spring.data.redis` 与 Web/Validation。starter 在缺少 `RedissonClient` 时按 `spring.data.redis` 自动创建，已有 Bean 则复用。

见 `src/main/resources/application.yml`：

- `bus.enabled=true`、`bus.domains` 列出 `example-product`
- `bus.schema-update=true`：启动时自动建缺失的总线表；正式接入默认 `false`，按 `META-INF/data-sync/README.md` 执行脚本
- `bus.kafka.bootstrap-servers` 指向 Kafka、数据源与 Redis 地址
- `logging.pattern.console` 打印 `traceId`

## 要写的代码

1. 用 `DomainKey` 定义域，下发快照 `ExampleProduct` 与持久化实体 `ProductEntity` 分开，禁止直接下发 ORM 实体。
2. 租户级数据：域类继承 `TenantDataDomain`，Mapper 继承 `TenantSnapshotReader` 并在 `ProductMapper.xml` 写四条查询；`selectSnapshots` 必须能读到已逻辑删除的行。
3. 业务写方法标注 `@Transactional(rollbackFor = Exception.class)`，先写业务表，再在同一事务内调用 `ChangePublisher.publish` 或 `delete`。见 `ProductService`。
4. 手动重发从 `DomainRegistry.republishService(domain)` 建批、查进度，见 `RepublishController`。

## 业务接口

响应统一为 `{success, code, message, data, traceId}`，`traceId` 在响应体、响应头与日志中一致。

| 方法与路径 | 说明 |
|---|---|
| `POST /api/v1/products` | 新增商品（CREATE），同事务写业务表并发布 |
| `PUT /api/v1/products/{id}` | 修改商品（UPDATE），校验路径主键与请求主键一致及租户归属 |
| `DELETE /api/v1/products/{id}?tenantId=` | 逻辑删除并发布 DELETE |
| `GET /api/v1/products/{id}?tenantId=` | 查询单个商品 |
| `GET /api/v1/products?tenantId=&pageNo=&pageSize=` | 分页查询商品（pageSize 上限 200） |
| `POST /api/v1/republish` | 按租户对 `example-product` 手动建重发批次 |
| `GET /api/v1/republish/{batchId}?tenantId=` | 查询重发批次进度 |

示例调用：

```bash
curl -X POST http://127.0.0.1:9992/api/v1/products -H 'Content-Type: application/json' \
  -d '{"id":1001,"tenantId":1,"name":"无线鼠标","price":89.00,"counter":0}'

curl -X PUT http://127.0.0.1:9992/api/v1/products/1001 -H 'Content-Type: application/json' \
  -d '{"id":1001,"tenantId":1,"name":"无线鼠标静音版","price":99.00,"counter":1}'

curl -X POST http://127.0.0.1:9992/api/v1/republish -H 'Content-Type: application/json' \
  -d '{"tenantId":1}'
```

`tenantId` 由请求传入仅用于本机联调；真实服务应从登录上下文获取并校验数据归属。

## 如何启动

先启动消费者，再在仓库根目录执行（默认端口 9992）：

```bash
mvn -pl data-sync-example/producer -am spring-boot:run
```

## 如何确认接入成功

1. 调用 `POST /api/v1/products` 返回 `success=true`；`example_producer.example_product` 出现对应商品。
2. 提交成功后 `bus_outbox` 出现该事件；relay 投递成功时 `status=1` 且 `is_deleted=1`。
3. Kafka 默认 topic 为 `bus.v1.example-product`。
4. 以已存在主键再次 `POST` 返回 409；业务表与 `bus_outbox` 同事务回滚，不会产生 Kafka 消息。
5. 若消费者已启动，其 `mirror_example_product` 应出现对应商品；删除行 `is_deleted=1`。
