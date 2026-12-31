# data-sync-bus

**基于 Spring Boot Starter 的业务变更总线**：业务在同一个数据库事务里更新业务表并登记变更，Starter 将变更可靠投递到 Kafka；下游既能幂等维护镜像数据，也能通过事务收件箱驱动可靠通知。

[完整文档站点](https://yuan686.github.io/data-sync-bus/) · [快速上手](https://yuan686.github.io/data-sync-bus/guide/quick-start) · [Relay 投递机制专题](https://yuan686.github.io/data-sync-bus/guide/relay) · [GitHub Issues](https://github.com/yuan686/data-sync-bus/issues)

## 解决的问题

在业务事务中直接发送 Kafka 或调用外部服务，会遇到两类无法靠重试消除的双写问题：

- 业务事务回滚，但消息已经发出，形成无效事件；
- 业务事务提交成功，但消息发送失败，下游永远缺失这次变更。

`data-sync-bus` 采用 **Transactional Outbox + Relay**：事务内只写数据库（业务表 + `bus_outbox` + `bus_aggregate_version`），提交后由后台 Relay 按分片领取并发送到 Kafka，失败走有界重试与死信，消费端用 `aggregate_version` 或 Inbox 保证幂等。

![核心链路](docs/public/diagrams/home-flow.svg)

## 核心能力

| 能力 | 说明 |
|---|---|
| 事务内 Outbox | `PAYLOAD` 写完整快照；`ID` 模式只登记主键，投递前回查快照；`DELETE` 发送空对象 `{}` |
| Relay 可靠投递 | 按 `aggregateId` 分片、Redisson 分片锁竞争处理权、数据库行租约与 `claim_token` 保护状态回写 |
| 失败恢复 | 指数退避重试、不可重试错误与重试超限进入 `bus_dead_letter`，保留原 `event_id` 支持人工重放 |
| 全量回填 | 「租户 → 范围 → 主键」三级游标分块读取，复用 Outbox 与 Relay；支持夜间窗口、速率与背压控制 |
| 幂等镜像同步 | 声明 `MirrorDefinition` 即按 `aggregate_version` 条件 UPSERT，旧版本不会覆盖新数据 |
| 可靠通知（可选） | 事务 Inbox 去重 + Notification Intent 状态机，批量领取降低投递时延；将外部发送与 Kafka 消费解耦 |
| 扩展点 | 渠道适配器支持 Spring Bean 与 Java SPI 双注册、`NotificationEventInterceptor` 责任链、指标装饰器与 Micrometer 渠道指标 |
| 可观测 | Micrometer 指标、健康检查、`总线告警` 结构化日志与消费回调 |

**语义边界**：生产端投递为 at-least-once，消费端幂等实现 effectively-once processing，不承诺端到端 exactly-once；`Delivered` 仅代表渠道受理，不等于用户已收到或已读；本仓库不内置短信/邮件/推送渠道实现。

## 模块与版本

当前版本 `1.0.8`（JDK 21，Spring Boot 3.5.16）。依赖方向单向：`producer-starter → common`、`consumer-starter → common`、`notification-starter → consumer-starter`。

| 模块 | 职责 |
|---|---|
| `data-sync-common` | `DomainKey`、`MessageEnvelope`（v2）、`EnvelopeCodec`、枚举与重发 DTO |
| `data-sync-producer-spring-boot-starter` | Outbox、Relay、死信、回填、清理与监控的自动装配 |
| `data-sync-consumer-spring-boot-starter` | Kafka 消费、镜像表幂等写入、`ChangeHandler`、追平与指标 |
| `data-sync-notification-spring-boot-starter` | 可选可靠通知：事务 Inbox、通知意图与渠道 SPI |
| `data-sync-example` | 可运行的生产端/消费端示例服务（不发布） |

## Maven 依赖

```xml
<!-- 生产端：事务内 Outbox + Relay -->
<dependency>
    <groupId>io.github.yuan686</groupId>
    <artifactId>data-sync-producer-spring-boot-starter</artifactId>
    <version>1.0.8</version>
</dependency>

<!-- 消费端：幂等镜像同步 / ChangeHandler -->
<dependency>
    <groupId>io.github.yuan686</groupId>
    <artifactId>data-sync-consumer-spring-boot-starter</artifactId>
    <version>1.0.8</version>
</dependency>

<!-- 可选：可靠通知（传递依赖消费端 Starter） -->
<dependency>
    <groupId>io.github.yuan686</groupId>
    <artifactId>data-sync-notification-spring-boot-starter</artifactId>
    <version>1.0.8</version>
</dependency>
```

## 最小使用示例

**生产端**：定义数据域，在业务事务内发布变更。

```java
DomainKey<Product> PRODUCT = DomainKey.of("product", Product.class);

@Service
public class ProductService {
    private final ProductMapper mapper;
    private final ChangePublisher publisher;

    @Transactional(rollbackFor = Exception.class)
    public void create(Product product) {
        mapper.insert(product);
        publisher.publish(PRODUCT, product.getTenantId(), List.of(product.getId()), Operation.CREATE);
    }
}
```

```yaml
bus:
  enabled: true
  schema-update: true
  domains: [product]
  kafka:
    bootstrap-servers: 127.0.0.1:9092
```

**消费端**：声明镜像定义，Starter 负责订阅、建表补列、版本条件写入与位点提交。

```java
@Bean
MirrorDefinition<Product> productMirror() {
    return MirrorDefinition.of(PRODUCT)
        .table("mirror_product")
        .key("id")
        .column("name", Product::getName)
        .column("price", Product::getPrice)
        .deleted(Product::getIsDeleted)
        .ddl("bus/mirror_product.sql");
}
```

```yaml
data-sync:
  consumer:
    bootstrap-servers: 127.0.0.1:9092
    # 事件留痕默认开启：每条投递一行写入 bus_consumer_event_log，与镜像写入同事务，重投幂等
    event-log:
      enabled: true
      # table: mydb.bus_consumer_event_log
    domains:
      product:
        enabled: true
        schema-update: true
```

通知场景改用 `NotificationHandler` 与 `NotificationSender`，详见[可靠通知 Starter](https://yuan686.github.io/data-sync-bus/guide/notification)。

## 运行要求与依赖

| 组件 | 要求 |
|---|---|
| JDK / Spring Boot / Maven | JDK 21、Spring Boot 3.5.x、Maven 3.9+ |
| MySQL 5.7.8+（8.x 已回归验证） | 必需：`json` 列、`ON DUPLICATE KEY UPDATE`、`NOW(3)`（均为 5.7 支持项）；SQL 依赖 MySQL 语法 |
| Kafka | 必需：生产端 `kafka-clients` Producer，消费端 Consumer |
| Redis | 仅生产端 `bus.enabled=true` 时必需（Redisson 分片锁、广播唤醒）；只写 Outbox（`bus.outbox.enabled=true`）及消费端都不需要 |
| 数据库驱动与连接池 | Starter 不包含，由接入工程自行提供（如 `mysql-connector-j`、`spring-boot-starter-jdbc`） |

自动建表：`bus.schema-update=true` 仅创建生产端缺失的 4 张表、不改动已有表；消费端镜像表与通知表可补缺列/索引；事件留痕表 `bus_consumer_event_log` 随 `event-log.enabled=true` 自动创建；生产环境建议按 `META-INF/data-sync*/*.sql` 脚本由 DBA 管理表结构。

## 文档与示例

- [项目总览](https://yuan686.github.io/data-sync-bus/guide/overview) · [架构概览](https://yuan686.github.io/data-sync-bus/guide/architecture)
- 核心原理：[Outbox 与版本](https://yuan686.github.io/data-sync-bus/guide/outbox) · [Relay 专题](https://yuan686.github.io/data-sync-bus/guide/relay) · [全量回填](https://yuan686.github.io/data-sync-bus/guide/backfill) · [消费端幂等](https://yuan686.github.io/data-sync-bus/guide/consumer-internals) · [Inbox 与 Intent](https://yuan686.github.io/data-sync-bus/guide/inbox)
- 接入与运维：[生产端](https://yuan686.github.io/data-sync-bus/guide/producer) · [消费端](https://yuan686.github.io/data-sync-bus/guide/consumer) · [可靠通知](https://yuan686.github.io/data-sync-bus/guide/notification) · [线协议](https://yuan686.github.io/data-sync-bus/guide/protocol) · [扩展开发](https://yuan686.github.io/data-sync-bus/guide/extension) · [部署运维](https://yuan686.github.io/data-sync-bus/guide/operations) · [FAQ](https://yuan686.github.io/data-sync-bus/guide/faq)
- 本地示例启动：`mvn clean install "-Dmaven.test.skip=true"` 后参考 [data-sync-example/README.md](data-sync-example/README.md) 或[快速上手](https://yuan686.github.io/data-sync-bus/guide/quick-start)。

## 贡献与许可

欢迎提交 [Issue](https://github.com/yuan686/data-sync-bus/issues) 与 Pull Request；构建与测试约定见[构建、测试与贡献](https://yuan686.github.io/data-sync-bus/guide/contributing)。

基于 [Apache License 2.0](LICENSE) 发布。
