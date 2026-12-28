# 消费者示例

可运行的消费者业务服务，只包含消费端。接入方只引入 `data-sync-consumer-spring-boot-starter`。同一进程同时消费两个域：

- `example-product`：直接用消息里的商品快照写 `mirror_example_product`。
- `example-product-detail`：生产端 ID 模式会在投递前回查完整详情，消费端同样直接用消息快照写 `mirror_example_product_detail`。

两种模式落到镜像表后都是完整业务行，查询接口返回的内容形态一致。示例再暴露按租户分页查询商品镜像、商品详情镜像的接口。

> 本示例只演示数据同步（`MirrorDefinition` 写镜像表）。消息通知是不写镜像表、只注册 `ChangeHandler` 的另一条消费路径，根 README 第 8 节有接入示例与通知场景的幂等、回放注意事项。

代码位置：

- 启动类：`src/main/java/com/datasync/example/consumer/ExampleConsumerApplication.java`
- 数据同步接入：`src/main/java/com/datasync/example/consumer/bus/`
  - 消息载荷约定：`ExampleProduct.java`、`ExampleProductDetail.java`
  - 镜像表定义：`ExampleConsumerConfiguration.java`
- 查询接口：`mapper/`、`src/main/resources/mapper/`、`service/`、`controller/`
- 统一响应与异常：`data-sync-example/common/`
- 配置：`src/main/resources/application.yml`
- 镜像表 DDL：`src/main/resources/bus/mirror_example_product.sql`、`bus/mirror_example_product_detail.sql`

## 准备

先在仓库根目录安装 starter：

```bash
mvn clean install "-Dmaven.test.skip=true"
```

本机准备 MySQL（3306）、Kafka（9092），地址均为 `127.0.0.1`。本示例数据源库只用 `example_consumer`，连接密码由环境变量 `DB_PASSWORD` 注入（账号可用 `DB_USERNAME` 覆盖，默认 `root`），`EXAMPLE_AUTH_TOKEN` 与 `EXAMPLE_AUTH_TENANT_ID` 注入示例鉴权令牌与租户身份；消费者不连 Redis。先启动本消费者，再启动生产者；topic 尚未创建时消费者会等待，不算失败。

## 依赖与配置

```xml
<dependency>
    <groupId>com.datasync</groupId>
    <artifactId>data-sync-consumer-spring-boot-starter</artifactId>
    <version>1.0.2</version>
</dependency>
```

同时提供业务数据源、MyBatis-Plus（供查询接口使用）与 Web。见 `src/main/resources/application.yml`：

- `data-sync.consumer.bootstrap-servers` 指向 Kafka
- `data-sync.consumer.domains.example-product.enabled=true`
- `data-sync.consumer.domains.example-product-detail.enabled=true`
- 数据源与 `logging.pattern.console`（打印 `traceId`）

`schema-update` 默认打开，启动时按 `MirrorDefinition.ddl` 建镜像表并补缺列缺索引；镜像表业务列必须允许 NULL。域名含下划线时，YAML 键写成 `"[a_b]"`。

## 要写的代码

1. 每个域注册一个 `MirrorDefinition` Bean，声明域、表名、主键、业务列、删除标记与 DDL，见 `ExampleConsumerConfiguration`。总线维护列 `tenant_id`、`is_deleted`、`occurred_at`、`aggregate_version`、`synced_time` 不需要映射。订阅、幂等写入、位点提交、失败重试与追平全部由 starter 处理，不需要建 `bus_inbox` 或 `bus_consumer_dead_letter`，也不需要处理重复投递。
2. 业务查询直接读镜像表，见 `MirrorService`、`ProductDetailMirrorService`。starter 默认每批打印一条处理条数与消息 ID；需要自定义日志时注册自己的 `ConsumeLogCallback` Bean 即可。不写镜像表、只做判断或回调时，开启该域并注册 `ChangeHandler.of(...)`，见仓库根目录 README 消费端第 8 节。

## 要建的表

镜像表脚本交给 `MirrorDefinition.ddl`，由 starter 按 `schema-update=true` 自动创建，无需手工建表；关闭 `schema-update` 时自行执行 `bus/` 下对应脚本。生产库的总线表不在本消费者库。

## 业务接口

响应统一为 `{success, code, message, data, traceId}`，`traceId` 在响应体、响应头与日志中一致。所有接口均需 `Authorization: Bearer $EXAMPLE_AUTH_TOKEN`，租户从认证上下文取得。

| 方法与路径 | 说明 |
|---|---|
| `GET /api/v1/products?pageNo=&pageSize=` | 分页查询当前租户的商品镜像（pageSize 上限 200） |
| `GET /api/v1/product-details?pageNo=&pageSize=` | 分页查询当前租户的商品详情镜像（pageSize 上限 200） |

```bash
AUTH="-H Authorization:Bearer:$EXAMPLE_AUTH_TOKEN"

curl "http://127.0.0.1:9991/api/v1/products?pageNo=1&pageSize=20" "$AUTH"
curl "http://127.0.0.1:9991/api/v1/product-details?pageNo=1&pageSize=20" "$AUTH"
```

## 如何启动

在仓库根目录启动本应用（默认端口 9991）：

```bash
mvn -pl data-sync-example/consumer -am spring-boot:run
```

再启动生产者并调用其商品、详情接口发布数据。

## 如何确认接入成功

1. 库中应出现 `mirror_example_product` 与 `mirror_example_product_detail`。
2. 生产者发布商品后，`GET /api/v1/products?pageNo=1&pageSize=20` 应看到对应商品；逻辑删除行 `is_deleted=1` 且保留名称。
3. 生产者发布详情后，`GET /api/v1/product-details?pageNo=1&pageSize=20` 应看到标题和正文；这些字段来自 Kafka 完整快照。
4. 重复投递或旧版本重放不会覆盖镜像表已存储的新版本（starter 按 `aggregate_version` 条件写入）。
