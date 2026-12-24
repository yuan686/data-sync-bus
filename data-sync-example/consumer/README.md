# 消费者示例

可运行的消费者业务服务，只包含消费端。接入方只引入 `data-sync-consumer-spring-boot-starter`：示例注册 `example-product` 域的镜像表定义，starter 订阅 `bus.v1.example-product` 并把生产者投递的商品快照写入 `mirror_example_product`，示例再暴露一个查询所有商品信息接口。

代码位置：

- 启动类：`src/main/java/com/datasync/example/consumer/ExampleConsumerApplication.java`
- 消息载荷约定：`ExampleProduct.java`
- 镜像表定义（消息监听接入）：`config/ExampleConsumerConfiguration.java`
- 查询接口：`mapper/MirrorMapper.java`、`src/main/resources/mapper/MirrorMapper.xml`、`service/MirrorService.java`、`controller/MirrorController.java`
- 统一响应与异常：`common/`
- 配置：`src/main/resources/application.yml`
- 镜像表 DDL：`src/main/resources/ddl/mirror_example_product.sql`

## 准备

先在仓库根目录安装 starter：

```bash
mvn clean install
```

本机准备 MySQL（3306）、Kafka（9092），地址均为 `127.0.0.1`。本示例数据源库只用 `example_consumer`，账号密码写在 `application.yml`（默认 `root/123456`），请按本机环境调整；消费者不连 Redis。先启动本消费者，再启动生产者；topic 尚未创建时消费者会等待，不算失败。

## 依赖与配置

```xml
<dependency>
    <groupId>com.datasync</groupId>
    <artifactId>data-sync-consumer-spring-boot-starter</artifactId>
    <version>1.0.0</version>
</dependency>
```

同时提供业务数据源、MyBatis-Plus（供查询接口使用）与 Web。见 `src/main/resources/application.yml`：

- `data-sync.consumer.bootstrap-servers` 指向 Kafka
- `data-sync.consumer.domains.example-product.enabled=true` 打开 `example-product` 域消费
- 数据源与 `logging.pattern.console`（打印 `traceId`）

`schema-update` 默认打开，启动时按 `MirrorDefinition.ddl` 建镜像表并补缺列缺索引；镜像表业务列必须允许 NULL。域名含下划线时，YAML 键写成 `"[a_b]"`。

## 要写的代码

1. 注册 `MirrorDefinition` Bean，声明域、表名、主键、业务列、删除标记与 DDL，见 `ExampleConsumerConfiguration`。总线维护列 `tenant_id`、`is_deleted`、`occurred_at`、`aggregate_version`、`synced_time` 不需要映射。订阅、幂等写入、位点提交、失败重试与追平全部由 starter 处理，不需要建 `bus_inbox` 或 `bus_consumer_dead_letter`，也不需要处理重复投递。
2. 业务查询直接读镜像表，见 `MirrorService`。starter 默认还会按 info 打印每条收到的消息摘要和每批消息条数及全部主键 ID；需要自定义日志时注册自己的 `ConsumeLogCallback` Bean 即可。

## 要建的表

镜像表脚本交给 `MirrorDefinition.ddl`，由 starter 按 `schema-update=true` 自动创建，无需手工建表；关闭 `schema-update` 时自行执行 `ddl/mirror_example_product.sql`。生产库的总线表不在本消费者库。

## 业务接口

响应统一为 `{success, code, message, data, traceId}`，`traceId` 在响应体、响应头与日志中一致。

| 方法与路径 | 说明 |
|---|---|
| `GET /api/v1/products` | 查询镜像表中的所有商品 |

```bash
curl 'http://127.0.0.1:9991/api/v1/products'
```

## 如何启动

在仓库根目录启动本应用（默认端口 9991）：

```bash
mvn -pl data-sync-example/consumer -am spring-boot:run
```

再启动生产者并调用其商品接口发布数据。

## 如何确认接入成功

1. 库中应出现 `mirror_example_product`。
2. 生产者发布后，`GET /api/v1/products` 应看到对应商品；逻辑删除行 `is_deleted=1` 且保留名称。
3. 重复投递或旧版本重放不会覆盖镜像表已存储的新版本（starter 按 `aggregate_version` 条件写入）。
