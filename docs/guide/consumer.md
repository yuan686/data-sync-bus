# 消费端 Starter

`data-sync-consumer-spring-boot-starter` 提供两条共用订阅、解析、退避重试、位点提交与追平状态的消费路径：

- **数据同步**：声明 `MirrorDefinition`（默认 `writer=jdbc`），由 starter 按版本幂等写入镜像表。
- **消息通知**：不声明镜像表，只注册 `ChangeHandler`，把变更交给接入方判断后通过自己的渠道发送通知；不要求数据源。
- **先同步再通知**：两者同时注册（`writer=jdbc`），镜像写入成功后再执行 `ChangeHandler`。

> 需要框架负责本地防重、事务一致与外部发送重试时，请使用可选模块 [可靠通知 Starter](/guide/notification)。`ChangeHandler` 只保证变更至少一次送达处理器，处理器可能重复执行。

本页是接入与配置参考；线程模型、版本条件 UPSERT、位点提交、Rebalance 与失败恢复的完整原理见[消费端幂等与恢复](/guide/consumer-internals)。

## 1. 引入依赖

```xml
<dependency>
    <groupId>io.github.yuan686</groupId>
    <artifactId>data-sync-consumer-spring-boot-starter</artifactId>
    <version>1.0.8</version>
</dependency>
```

引入这一个依赖即可，不需要额外引入其他消费端模块或手工组装消费线程/写入器。

- 写镜像表时接入工程需要提供 `DataSource` 与 JDBC 驱动（如 `mysql-connector-j`、`spring-boot-starter-jdbc`）；某域只注册 `ChangeHandler`、不写镜像表时，该域不要求数据源。
- 不需要 Redis，也不要求 MyBatis / MyBatis-Plus（starter 使用 `JdbcTemplate` 直接写镜像表）。
- 自动配置类 `DataSyncConsumerAutoConfiguration` 引入依赖即装载，但**只有 `data-sync.consumer.domains.<domain>.enabled=true` 的域才启动消费线程**；未开启任何域时 `DataSyncConsumers` 仍可注入（状态为未追平）。

## 2. 快速接入数据同步

### 2.1 声明数据域与镜像表

每个域注册一个 `MirrorDefinition<P>` Bean：

```java
@Configuration
public class ExampleConsumerConfiguration {

    @Bean
    MirrorDefinition<ExampleProduct> exampleProductMirror() {
        return MirrorDefinition.of(ExampleProduct.PRODUCT)
                .table("mirror_example_product")
                .key("product_id")
                .column("product_name", ExampleProduct::getName)
                .column("price", ExampleProduct::getPrice)
                .column("counter", ExampleProduct::getCounter)
                .column("changed_at", ExampleProduct::getChangedAt)
                .deleted(ExampleProduct::getIsDeleted)
                .ddl("bus/mirror_example_product.sql")
                .build();
    }
}
```

`MirrorDefinition` 规则（`build()` 时校验，不合法直接抛 `IllegalArgumentException`）：

- `table`、`key`、至少一个 `column`、`deleted` 必填；漏配立即失败。
- `deleted` 是从整行快照读取逻辑删除标记的函数（`1` 表示已删除）。
- `key` 列由消息聚合主键写入，**不要在 `column` 中重复映射主键列**。
- 由总线维护的列不能再映射：`tenant_id`、`is_deleted`、`occurred_at`、`aggregate_version`、`synced_time`；已存在或列名重复都会失败。
- `ddl` 是建表脚本的 classpath 路径；默认 `schema-update=true` 时必填，关闭后可不提供。
- 表名默认取定义里的 `table`，可被 `data-sync.consumer.domains.<domain>.table` 覆盖（可带库名 `db.table`）。
- 同一域重复注册多个 `MirrorDefinition` 会在启动时报错。

### 2.2 镜像表 DDL 模板

镜像表由 starter 按 `MirrorDefinition.ddl` 自动创建/补列。脚本要求 `CREATE TABLE` 中**每列、每个索引各占一行**，列名与索引名用反引号包裹，表名与 `MirrorDefinition` 的默认 `table` 一致：

```sql
CREATE TABLE IF NOT EXISTS `mirror_example_product` (
  `product_id` bigint NOT NULL COMMENT '商品ID',
  `tenant_id` bigint NOT NULL COMMENT '租户ID',
  `product_name` varchar(64) DEFAULT NULL COMMENT '商品名称',
  `price` decimal(10,2) DEFAULT NULL COMMENT '售价',
  `counter` int DEFAULT NULL COMMENT '计数',
  `changed_at` datetime(3) DEFAULT NULL COMMENT '业务修改时间',
  `is_deleted` tinyint(1) NOT NULL DEFAULT 0 COMMENT '逻辑删除',
  `occurred_at` datetime(3) DEFAULT NULL COMMENT '事件时间',
  `aggregate_version` bigint DEFAULT NULL COMMENT '聚合版本',
  `synced_time` datetime(3) DEFAULT NULL COMMENT '同步时间',
  `created_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
  `updated_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',
  PRIMARY KEY (`product_id`),
  KEY `idx_tenant` (`tenant_id`, `is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='商品镜像表';
```

必备列与约束：

| 列 | 说明 |
|---|---|
| 主键列（如 `product_id`） | `MirrorDefinition.key` 指定的列，主键值取消息 `aggregateId` |
| `tenant_id` | 消息 `tenantId`，写入时自动填充 |
| 业务列 | 必须允许 NULL（删除消息可能先插入只含主键与删除标记的行），类型与快照字段对应 |
| `is_deleted` | 由消息 `op=DELETE` 或快照删除标记决定，删除只置 1 不物理删除 |
| `occurred_at` | 事件时间，取信封 `occurredAt` |
| `aggregate_version` | 版本条件列，幂等写入依赖它 |
| `synced_time` | 本地写入时间 `NOW(3)`，用于同步指标 |
| `created_time` / `updated_time` | 模板示例，由库默认值填充。创建人、更新人若需要镜像，作为业务列自行声明并由快照同步 |

### 2.3 最小配置

```yaml
spring:
  application:
    name: example-consumer
  datasource:
    url: jdbc:mysql://127.0.0.1:3306/example_consumer?useSSL=false
    username: root
    password: ${DB_PASSWORD}

data-sync:
  consumer:
    bootstrap-servers: 127.0.0.1:9092
    # 事件留痕默认开启，无需配置；下例为关闭或改表名时的写法
    # event-log:
    #   enabled: true
    #   table: bus_consumer_event_log
    domains:
      example-product:
        enabled: true
        # topic: bus.v1.example-product                # 默认按域名推导
        # group-id: example-consumer.example-product   # 默认 {spring.application.name}.{domain}
        # writer: jdbc                                 # 默认写镜像表
        # table: mirror_example_product                # 覆盖 MirrorDefinition 的默认表名
        # data-source: primary                         # 指定数据源 Bean 名，默认主数据源
        # schema-update: true                          # 默认 true
        # rebuild: false
        # payload-mode: PAYLOAD                        # 生产端 ID 模式投递的也是完整快照，保持默认
```

说明：

- `bootstrap-servers` 必填；`group-id` 与 `topic` 有默认值，但**不同服务不得共用同一个消费组**。
- 域名含下划线时，YAML 键需写成 `"[a_b]"`。
- 消费组会自动创建/订阅；topic 尚未创建时消费者会等待并周期性打印「topic 尚未就绪，等待创建」，不算消费失败。
- 多个实例首次启动且 `schema-update=true` 时可能同时执行补列/加索引 DDL，建议先启动一个实例完成建表再扩容，或关闭自动更新改为发布前集中执行脚本。
- `kafka-properties` 可传原生 Kafka Consumer 配置（如 SASL/SSL）；`enable.auto.commit=false`、`auto.offset.reset`、反序列化器、`max.poll.records`、`bootstrap.servers`、`group.id` 由 starter 固定，不允许覆盖。

## 3. 建表与 schema-update

- 默认 `schema-update=true`：启动时按 `MirrorDefinition.ddl` 检查表；表不存在则 `CREATE TABLE`；表已存在则补齐缺失的列与索引（`ALTER TABLE ... ADD COLUMN / ADD KEY`）。**不删表、不删列、不改已有列**。需要建表权限与默认库（JDBC URL 指定库名；表名可带库名）。
- 设置为 `false`：自行执行镜像表脚本，此时 `MirrorDefinition.ddl` 可不配置。
- 脚本解析要求：`CREATE TABLE` 中每列、每个索引各占一行，列名/索引名用反引号包裹，否则无法识别缺失项；列名为大小写不敏感匹配。
- 字段类型发生不兼容变更时不会自动修改已有列，需要手工迁移（可先改脚本，再按需手工 `ALTER`）。

## 3.1 事件留痕（bus_consumer_event_log）

- 默认 `event-log.enabled=true`：每条投递的消息在消费端逐行留痕，完整记录快照 JSON（`payload_json`）、操作类型、来源、信封版本、`trace_id` 与 Kafka topic/分区/位点，**保证镜像覆盖掉的中间版本也有据可查，所有投递内容不丢失**。
- 与镜像写入在**同一个数据库事务**内提交：任一步失败整批回滚、位点不前进，由消费重试补齐；Kafka 重投时按 `event_id` 主键 `INSERT IGNORE` 幂等，不产生重复行。
- 表结构见 starter 内 `META-INF/data-sync-consumer/consumer-event-log.sql`，随开关自动建表；生产环境可交 DBA 预建，表名可用 `data-sync.consumer.event-log.table` 指定（可带库名）。
- `writer=custom` 的自定义处理域同样先留痕再调用处理器；不需要留痕时显式设置 `event-log.enabled=false`。
- 留痕表会持续增长，请按 `received_time` 建立归档策略（如保留 N 天后转储）。

## 4. 读写镜像表与追平判断

业务代码直接查镜像表；需要判断数据是否完整时注入 `DataSyncConsumers`：

```java
@Service
public class MirrorService {
    private final DataSyncConsumers consumers;

    public List<ProductMirrorVO> listProducts() {
        SyncStatus status = consumers.status(ExampleProduct.PRODUCT);
        if (!status.isCaughtUp()) {
            throw new IllegalStateException("镜像数据仍在追平，暂不可查询全集");
        }
        return mapper.listProducts();
    }
}
```

`SyncStatus` 字段：

| 方法 | 说明 |
|---|---|
| `isCaughtUp()` | 下游镜像表是否已完整。**首次接入（消费组无已提交位点）或 `rebuild=true` 时从「未追平」开始**，消费到启动时记录的末尾位点后变为已追平，之后不再变回；正常重启已有位点直接视为已追平 |
| `getLag()` | 本实例所分配分区未消费条数之和，未知为 `-1` |
| `getConsecutiveFailures()` | 连续写入失败次数 |
| `getLastError()` | 最近一次失败原因摘要 |
| `isSuspended()` | 是否因重试耗尽而暂停 |

行为补充：

- `DataSyncConsumers.status(DomainKey)` 对未开启的域返回新 `SyncStatus` 实例（`isCaughtUp()==false`）；`statuses()` 返回所有已开启域的状态（按域名）。
- `DataSyncConsumers` 提供 `start(domain)` / `stop(domain)`（按域启停）与 `resume(domain)`（恢复因重试耗尽而暂停的消费者）；实现 `SmartLifecycle`，容器启动时自动启动全部已开启域。
- 重建镜像表流程：清空/重建镜像表后，把该域配置 `rebuild: true` 启动。starter 会把消费组位点重置到最早并从头消费，追平后 `caughtUp=true`；随后将 `rebuild` 改回 `false`（否则每次启动都会重放）。重建必须在单实例中执行且 `concurrency=1`；启动校验会拒绝同进程并发重建，但无法阻止多个实例同时以 `rebuild=true` 启动而互相重置位点。重建期间不要对未追平表提供全集查询。
- 重建注意事项：`rebuild=true` 会重写消费组提交位点，且追平期间生产端仍可能有实时变更；不要把 `rebuild` 用于通知场景（通知模块独立订阅且不使用 `rebuild`）。

## 5. 写入幂等与失败处理

### 5.1 并发与批处理

- **按分区并发、按批写入**：每个域默认一个消费线程；`concurrency` 可配 1~64，表示同一消费组内启动多个 `KafkaConsumer`，每个消费者独占分配到的分区（同一分区仍单线程处理）。`concurrency>1` 时每个分区由其中一个消费者顺序处理，不同分区并行。
- 单个消费者 `poll` 一批（最多 `batch-size` 条）后整批解析并写入；解析失败（字段缺失、类型不匹配、模式不匹配、域不一致、非 DELETE 空 payload 等）视为整批失败进入重试路径。
- 同域多个消费者的状态由 `AggregateSyncStatus` 聚合：全部追平才算追平、任一暂停即暂停、lag 求和。

### 5.2 同批折叠与版本条件写入

- **同批折叠**（`BatchLatest`）：同一批内同一聚合保留 `aggregate_version` 最大的一条；若该条是 `DELETE`，再带上同批中该主键最后一条非删除快照（版本须小于删除版本），先落快照行，再置删除，避免删除事件把业务列清空或只剩删除标记。
- **更新 SQL**：`INSERT ... ON DUPLICATE KEY UPDATE` 只在 `VALUES(aggregate_version) >= COALESCE(aggregate_version, 0)` 时覆盖每个业务列、`is_deleted`、`occurred_at`、`synced_time`；`aggregate_version` **最后更新**（MySQL 从左到右赋值语义，避免前面列读到新版本）。
- **删除 SQL**：只置 `is_deleted=1`（并更新 `occurred_at`、`synced_time`，同版本条件），不清空业务列、不物理删除。
- 重复投递、旧消息重放、位点提交失败后的重投都由版本条件跳过，接入方不需要 inbox 去重表。
- 版本相等也允许覆盖：等价于同一事件重放，或没有版本号的旧消息（`aggregateVersion=0`）。

### 5.3 位点提交

- 写库事务成功后 `commitSync` 提交位点；提交失败只告警（消息会被重投并由版本条件跳过）。
- `processed` 在内存中保留已成功写库的位点；分区被收回时（`onPartitionsRevoked`）提交一次，减少重平衡导致的重复消费。
- 位点提交失败或重平衡后同一条消息可能再次进入处理器/回调，因此 `ChangeHandler` 与 `ConsumeLogCallback` 必须幂等/容忍重复。

### 5.4 失败退避、暂停与恢复

- 写入失败时停在本批、`rewind` 到各分区首条 offset 并提交位点前重试；等待退避期间不会 `poll`。
- `max-attempts`（默认 8，包含首次尝试）决定最多尝试几次；`retry-backoff-max`（默认 30 秒）只封顶单次等待，不推导尝试次数。退避按 `min(1000ms·2^(failedAttempts-1), retry-backoff-max)` 计算。
- 启动校验保证最坏退避等待之和小于 Kafka `max.poll.interval.ms`（默认 300 秒），避免合法配置把消费者踢出消费组；业务处理本身与单次数据库阻塞也应控制在该间隔内。
- 尝试次数耗尽后**暂停该消费者并保留位点**，不跳过消息、不写消费端失败表；暂停期间仍 `poll` 维持消费组身份，但暂停全部分配分区。新分配分区也会立即暂停。
- 排查修复后调用 `DataSyncConsumers.resume(domain)` 从保留位点恢复；没有暂停中的消费者时返回 `false`。恢复后从暂停批次重新处理。
- 连续失败达到 `alert-after-failures`（默认 5）输出 `ERROR` 级「数据同步 `<domain>` 告警」日志；`SyncStatus.isSuspended()` 变为 true，健康检查转为 DOWN。
- 消费线程意外异常（非主动停止）会记录告警并按退避 sleep 后重建消费者（`WakeupException` 在运行中也被视为意外唤醒并重建）。
- `ConsumerProperties.pollTimeout` 内部默认 100ms，目前未对外暴露配置。

### 5.5 线程停止

`ConsumerWorker.stop` 先 `wakeup()` 让消费者尽快离开消费组，等待线程结束（最多 10 秒），超时才中断；避免直接中断导致分区等待会话超时才重新分配。

## 6. 自定义处理与消息通知（`ChangeHandler`）

### 6.1 接入方式

某域只想拿到变更后自行判断、回调、发送通知或做其他处理、不落镜像表时，开启该域并注册处理逻辑即可。不必写 `MirrorDefinition`、不必实现 Writer，也不必再配 `writer=custom`：

```java
@Bean
ChangeHandler<ExampleProduct> exampleProductHandler() {
    return ChangeHandler.of(ExampleProduct.PRODUCT, change -> {
        // 自行判断或执行可在本地事务中幂等完成的处理。失败抛异常，starter 会重试，耗尽后暂停分区。
    });
}
```

```yaml
data-sync:
  consumer:
    bootstrap-servers: 127.0.0.1:9092
    domains:
      example-product:
        enabled: true
```

约定：

- 该域没有 `MirrorDefinition` 但注册了 `ChangeHandler` 时，自动走自定义处理：不写镜像表、不执行 `schema-update`，也不要求 `DataSource`。也可显式写 `writer: custom`（此时必须有 `ChangeHandler`，否则启动失败）。
- 若同时注册了该域 `MirrorDefinition` 且未把 `writer` 设为 `custom`，仍按默认写镜像表；要只处理不落库需设 `writer: custom`。
- 快照类型取 `ChangeHandler.domain()`；与 `MirrorDefinition.domain()` 类型不一致时启动失败。
- 删除标记默认读 payload 的 `isDeleted`（Map 键、`getIsDeleted()` 或字段 `isDeleted`）；字段名不同时重写 `ChangeHandler.deleted(P)` 或（有镜像定义时）使用 `MirrorDefinition.deleted`。
- `handle` 在消费线程上同步执行。失败必须抛出，由 starter 按现有退避重试；不要吞异常或丢进异步线程后返回。`ChangeHandler.batch` 可按批处理。
- 处理必须幂等：位点提交失败或再均衡后同一批可能再次送达，同批内同一主键也可能出现多次（按分区内顺序排列）。
- 消费线程没有登录上下文，租户一律用 `change.getTenantId()`。
- `writer=jdbc` 时若也注册了该域 `ChangeHandler`，镜像写入成功后再调用 `handle`，便于落库后判断或回调；处理器失败会重试整批，镜像写入靠版本条件保持幂等，但处理器/通知仍可能重复，必须自行防重。
- `ConsumeLogCallback` 只是处理成功后的日志回调，异常会被忽略；业务判断与可失败回调请用 `ChangeHandler`。

### 6.2 消息通知示例

以「新建商品后通知关注用户」为例。`NotificationGateway` 是接入方自己的通知服务，不是 starter 提供的类：

```java
@Bean
ChangeHandler<ExampleProduct> productCreatedNotifier(NotificationGateway gateway) {
    return ChangeHandler.of(ExampleProduct.PRODUCT, change -> {
        // 全量回填是为了补数据，不是新的业务动作；通知场景通常跳过，避免补数触发批量通知。
        if (change.getSource() == ChangeSource.REPUBLISH || change.isDeleted()) {
            return;
        }
        if (change.getOp() != Operation.CREATE) {
            return; // 业务判断：这里只在新商品创建时通知；通知条件由接入方决定
        }
        ExampleProduct product = change.getPayload();
        // 收件人、模板、渠道由接入方决定；sendOnce 必须按幂等键去重，见 6.3。
        gateway.sendOnce("product-created:" + change.getTenantId() + ":" + change.getId()
                + ":" + change.getAggregateVersion(), product);
    });
}
```

`Change` 已带上做通知判断所需的上下文：

| 方法 | 说明 |
|---|---|
| `getPayload()` | 当前整行快照（PAYLOAD 模式一定非空；`DELETE` 为通过空对象构造的占位快照） |
| `getOp()` / `getSource()` / `isDeleted()` / `isRemoved()` | 消息性质；`isRemoved()` 表示操作类型是 `DELETE`，`isDeleted()` 表示写入后镜像行应视为已删除（`DELETE` 或快照删除标记） |
| `getTenantId()` | 租户（消费线程没有登录上下文） |
| `getId()` / `getAggregateVersion()` / `getEventId()` | 业务标识与幂等键素材；`eventId` 用于日志排查，不是镜像去重键 |
| `getOccurredAt()` | 事件写入时间（近似业务事务提交时间） |

### 6.3 通知场景的幂等、重放与上线注意

- **渠道由接入方负责**：starter 不提供短信、邮件、IM、站内信、App Push 等发送实现，也不负责收件人解析、订阅关系、模板渲染、频控与送达回执。`ChangeHandler` 只是轻量回调入口；可靠通知请使用 [可靠通知 Starter](/guide/notification)。
- **不要用日志回调发通知**：`ConsumeLogCallback` 异常会被忽略；「数据同步告警」日志是运维告警，两者都不是业务通知入口。
- **快照不是差值**：payload 只有本次变更后的当前整行，不包含旧值，也不包含通知文案。需要判断状态迁移或比较变化前后时，在业务侧保存旧状态，或在生产端把事件/通知任务建成独立数据域并记录足够信息。
- **直接回调的重复不受框架保护**：`ChangeHandler` 失败抛出后会整批重试，失败前已执行或同批内已成功的回调都可能再次进入。镜像表的版本条件不保护外部发送。需要由框架登记已处理和持久化发送任务的，使用可靠通知模块的 `NotificationHandler`；不要给任意 `ChangeHandler` 套一个去重表就宣称可靠，因为远程发送成功后、记录状态前仍可能失败。
- **区分实时变更与全量回填**：实时变更是 `source=CHANGE`；全量回填是 `source=REPUBLISH`、`op=SNAPSHOT`，每次回填都会生成新的 `eventId` 并递增 `aggregateVersion`。两者共用 topic 和同一个处理器，所以只做实时通知的处理器应显式跳过 `REPUBLISH`（或 `SNAPSHOT`）；不要指望按 `eventId` 去重来挡住补数。
- **确定通知的起始位置**：兼容消费端起始位置固定为 `earliest`，新建消费组首次启动或 `rebuild=true` 会重放历史消息。通知功能上线前应显式选择起点（如预置消费组位点），或使用可靠通知模块的 `NotificationHandler`（新订阅默认 `latest`，可显式配置）。
- **耗尽后暂停，不丢位点**：处理失败按 `max-attempts` 重试，耗尽后暂停分区并保留位点，不会提交越过失败消息的位点。排查后调用 `DataSyncConsumers.resume(domain)`；没有消费端死信表或自动跳过。生产端死信只覆盖投递 Kafka 失败，不覆盖通知发送。可靠通知模块会把外部发送放进通知意图表，渠道失败不占住 Kafka 分区。

## 7. 消息日志回调

本节只用于日志与观测，不是消息通知入口。

默认实现 `DefaultConsumeLogCallback` 每批处理完成后打印本批条数与消息 ID；单条明细只在 debug 输出，不打印 payload 原文。需要自定义日志格式或增强内容时，注册自己的 `ConsumeLogCallback` Bean 覆盖默认实现（`@ConditionalOnMissingBean(ConsumeLogCallback.class)`）：

```java
@Bean
ConsumeLogCallback myConsumeLogCallback() {
    return new ConsumeLogCallback() {
        @Override
        public void onReceived(ConsumedMessage message) {
            Change<?> change = message.change();
            log.info("sync domain={} key={} id={} version={} op={} source={}",
                    message.domain(), message.key(), change.getId(),
                    change.getAggregateVersion(), change.getOp(), change.getSource());
        }

        @Override
        public void onBatch(ConsumedBatch batch) {
            log.info("sync domain={} topic={} 本批 {} 条 ids={}",
                    batch.domain(), batch.topic(), batch.count(), batch.ids());
        }
    };
}
```

回调约定：

- `onReceived(ConsumedMessage)`：整批解析并处理成功后逐条调用；失败批次未提交前不会回调，代价是成功部分可能在重试后再次写入幂等目标。`ConsumedMessage` 提供 `domain`、`topic`、`partition`、`offset`、`key` 与 `change()`。
- `onBatch(ConsumedBatch)`：接口默认方法，每批处理成功后调用一次；提供 `domain`、`topic`、`count`（本批消息条数）、`ids`（本批已处理消息的聚合主键列表）。
- 回调在消费线程上执行，多域开启时同一 Bean 会被多个消费线程并发调用，实现必须线程安全且不得阻塞。
- 位点提交失败或重平衡重投时同一条消息可能再次回调，实现需能容忍重复。
- 回调抛出的异常会被忽略并汇总成一条警告日志，不影响处理与位点提交。
- `ConsumedMessage` 只携带消息元数据与解析后的 `Change`，不携带原始 JSON；自定义日志不得把 payload 中的 L3/L4 敏感字段原文写进日志。

## 8. ID 模式（按域可选）

默认 PAYLOAD 模式下，事务内完整快照进 outbox 与 Kafka，消费端直接写镜像表。按域可切换为 ID 模式：事务内只登记主键，提交后由生产端 starter 回调该域 `DataDomain.loadSnapshot`，再把完整快照投到 Kafka。两种模式消费端收到的都是完整业务行，**消费端保持默认 PAYLOAD，不必实现 `SnapshotLoader`**。

- 生产端：`bus.payload-mode: ID` 或 `bus.domain-payload-modes.<domain>: ID`。实时发布与回填在事务内都不读取完整快照；outbox 的 `payload_json` 为 `{}`。relay 领取后按主键批量回查，`DELETE` 不回查。回查失败或缺行不会投递空消息。
- 消费端：不必改 `payload-mode`。只有一种兼容旧链路的高级场景：消费端自行设置 `payload-mode: ID` 并注册该域 `SnapshotLoader` Bean，此时只接受 `schemaVersion=3` 的消息并在写库前回查整行；当前生产端 starter 不产生这种 Kafka 消息。

## 9. 配置项参考

前缀 `data-sync.consumer`。公共项只写一次，各域按需覆盖。

### 9.1 公共配置

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `bootstrap-servers` | - | Kafka 地址，必填 |
| `kafka-properties` | 空 | 追加 Kafka Consumer 原生配置（安全认证/SSL 等）；保留项不可覆盖 |
| `batch-size` | `500` | 单批拉取条数，1~1000 |
| `max-attempts` | `8` | 单条失败记录最多尝试次数（含首次），1~100；耗尽后暂停而非跳过 |
| `retry-backoff-max` | `30s` | 单次等待上限，不得小于 1 秒；不决定尝试次数 |
| `alert-after-failures` | `5` | 连续失败告警阈值，≥ 1 |
| `concurrency` | `1` | 同组 Kafka 消费者数，1~64；每个消费者独占其分区，同一分区仍单线程处理 |
| `health-enabled` | `false` | 是否注册名为 `dataSync` 的健康检查项 |

### 9.2 单域配置

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `domains.<domain>.enabled` | `false` | 是否开启该域消费 |
| `domains.<domain>.topic` | `bus.v1.<domain>` | 订阅 topic；长度 ≤ 128 |
| `domains.<domain>.group-id` | `<spring.application.name>.<domain>` | 消费组；长度 ≤ 128，不同服务不得共用 |
| `domains.<domain>.writer` | `jdbc` | `jdbc`（有镜像定义时写镜像表）或 `custom`（不写镜像表，必须有该域 `ChangeHandler`）。未声明镜像定义但注册了 `ChangeHandler` 时自动走自定义处理 |
| `domains.<domain>.table` | 定义里的 `table` | 覆盖镜像表名，可带库名。仅 `writer=jdbc` 生效 |
| `domains.<domain>.data-source` | 主数据源 | 指定数据源 Bean 名。仅 `writer=jdbc` 生效 |
| `domains.<domain>.schema-update` | `true` | 启动建表/补缺列缺索引。仅 `writer=jdbc` 生效 |
| `domains.<domain>.rebuild` | `false` | 重建镜像表后置 true，追平后改回 |
| `domains.<domain>.payload-mode` | `PAYLOAD` | 默认即可；生产端 ID 模式投递的也是完整快照 |
| `domains.<domain>.batch-size` | 继承公共项 | 按域覆盖单批条数 |
| `domains.<domain>.max-attempts` | 继承公共项 | 按域覆盖最大尝试次数 |
| `domains.<domain>.retry-backoff-max` | 继承公共项 | 按域覆盖单次退避上限 |
| `domains.<domain>.concurrency` | 继承公共项 | 按域覆盖消费者并发数 |
| `domains.<domain>.kafka-properties` | 空 | 在公共映射上覆盖本域 Kafka 原生配置；保留项不可覆盖 |

### 9.3 启动校验清单

启动阶段发现以下问题会直接失败并给出原因：

- `bootstrap-servers`、`topic`、`group-id` 为空；`group-id` / `topic` 超过 128 字符；
- `batch-size` 不在 1~1000、`max-attempts` 不在 1~100、`concurrency` 不在 1~64、`alert-after-failures < 1`、`retry-backoff-max < 1s`；
- 最坏退避等待之和 ≥ `max.poll.interval.ms`（默认 300 秒）；
- `kafka-properties` 覆盖保留项：`bootstrap.servers`、`group.id`、`enable.auto.commit`、`auto.offset.reset`、`max.poll.records`、`key.deserializer`、`value.deserializer`；
- `concurrency > 1` 同时配置 `group.instance.id`；
- `rebuild=true` 且 `concurrency > 1`；
- `writer` 不是 `jdbc` 或 `custom`；`writer=custom` 但没有该域 `ChangeHandler`；
- 已开启的域既无 `MirrorDefinition` 也无 `ChangeHandler`；
- 同一域重复注册 `MirrorDefinition` / `ChangeHandler` / `SnapshotLoader`；
- `payload-mode=ID` 但缺少该域 `SnapshotLoader`；
- `writer=jdbc` 且 `schema-update=true` 但没有配置 `ddl`，或缺少数据源；`MirrorDefinition` 与 `ChangeHandler` 快照类型不一致；
- 镜像表 DDL 脚本解析不到列（列/索引未按每行一条、反引号包裹）。

## 10. 可观测

指标前缀 `data-sync.consumer.<domain>`（需要 `MeterRegistry`，无则指标为空实现）：

| 指标 | 类型 | 说明 |
|---|---|---|
| `.lag` | Gauge | 本实例所分配分区未消费条数之和（未知 -1） |
| `.consecutive_failures` | Gauge | 连续写入失败次数 |
| `.caught_up` | Gauge | 是否已追平（1/0） |
| `.suspended` | Gauge | 是否因重试耗尽而暂停（1/0） |
| `.retries` | Counter | 失败后仍继续尝试的累计次数 |
| `.suspensions` | Counter | 重试预算耗尽而暂停分区的累计次数 |
| `.e2e_latency` | Timer | outbox 写入到下游表写入成功的时延（p50/p95/p99） |
| `.messages{source=CHANGE\|REPUBLISH}` | Counter | 写入成功消息计数 |

健康检查与日志：

- `data-sync.consumer.health-enabled=true` 时注册名为 `dataSync` 的 `CompositeHealthContributor`（`@ConditionalOnMissingBean(name="dataSync")`）；每个域的状态为：已暂停 → DOWN（reason 重试耗尽，分区已暂停）、未追平 → DOWN（reason 追平中）、否则 UP；详情包含 `lag`、`consecutiveFailures`、`suspended`、可选 `lastError`。短暂写入失败但仍在重试时不改变健康状态。
- 不要放进存活检查；就绪检查也挡不住经注册中心转发的调用，需要拦截的入口请在代码里判断 `SyncStatus.isCaughtUp()`。
- 失败日志关键字：「数据同步 `<domain>`告警」（连续失败、重试耗尽暂停、消费线程异常）、「数据同步 `<domain>` →」（正常推进信息，含每批条数）。

## 11. 扩展点

### 11.1 扩展点总览

| 扩展点 | 方式 | 是否可替换默认实现 | 说明 |
|---|---|---|---|
| 镜像表结构/列映射 | `MirrorDefinition` Builder | `writer=jdbc`（默认）时每个消费域一个 | 表名、主键、业务列、删除标记、DDL；总线保留列不可映射 |
| 自定义处理 / 消息通知 | `ChangeHandler.of` / `batch` 注册一个 Bean | 不写镜像表时必须提供 | 只写消费逻辑；失败抛异常触发重试；通知的渠道、模板与防重由接入方实现 |
| 消费域 | 注册多个 `MirrorDefinition` 或 `ChangeHandler` Bean + `domains.<domain>` | 配置 | 每个域独立消费线程、状态、指标 |
| 表名覆盖 | `domains.<domain>.table` | 配置 | 不改代码即可映射到不同镜像表，可带库名 |
| 数据源 | `domains.<domain>.data-source` 或提供 `DataSource` Bean | 配置 | 多库场景按域指定数据源 |
| 消费端 ID 回查 | 提供 `SnapshotLoader` Bean + `payload-mode: ID` | 可选（旧链路兼容） | 当前生产端不产生 `schemaVersion=3` 消息，默认 PAYLOAD 即可 |
| 消息日志 | 自定义 `ConsumeLogCallback` Bean | 是（`@ConditionalOnMissingBean`） | 替换默认日志实现；必须线程安全、不阻塞、容忍重复 |
| 健康检查项 | 自定义名为 `dataSync` 的 `CompositeHealthContributor` Bean | 是（`@ConditionalOnMissingBean(name="dataSync")`） | 替换默认健康聚合 |
| 消费总入口 | 自定义 `DataSyncConsumers` Bean | 是（`@ConditionalOnMissingBean`） | 高级场景整体替换域内消费者装配，需自行维持接口语义 |
| 指标 | 提供 `MeterRegistry` Bean | 可选 | 自动注册消费端指标 |
| Kafka 原生配置 | `data-sync.consumer.kafka-properties` / 域级 `kafka-properties` | 配置 | 认证/SSL/拦截器等；提交方式、起始位点、反序列化器、消费组与批大小固定 |

### 11.2 场景：镜像表新增列或索引

1. 在 `MirrorDefinition` 中追加 `.column("new_col", ExampleProduct::getNewField)`。
2. 在 `MirrorDefinition.ddl` 指向的脚本里追加一行列定义（或索引定义，保持每列/索引一行、反引号包裹）。
3. 以 `schema-update=true`（默认）重启：表已存在时 starter 自动 `ALTER TABLE ... ADD COLUMN` / `ADD KEY` 补齐缺失项，不删列不改类型。
4. 存量行的新列值为 NULL，需要历史数据补全时，由生产端发起全量重发（`op=SNAPSHOT`）重新下发当前整行。

注意：不要映射总线保留列（`tenant_id`、`is_deleted`、`occurred_at`、`aggregate_version`、`synced_time`）与主键列，否则 `MirrorDefinition.build()` 直接失败；新列必须允许 NULL。

### 11.3 场景：多域、多数据源、表名覆盖

多个域只需注册多个 `MirrorDefinition` Bean，并在配置里逐个开启：

```yaml
data-sync:
  consumer:
    bootstrap-servers: 127.0.0.1:9092
    domains:
      product:
        enabled: true
        table: db_product.mirror_product     # 覆盖定义默认表名，可带库名
        data-source: productDataSource       # 指定数据源 Bean 名
      category:
        enabled: true
        data-source: categoryDataSource
```

```java
@Configuration
public class ConsumerDataSources {
    @Bean DataSource productDataSource(...) { ... }
    @Bean DataSource categoryDataSource(...) { ... }
}
```

starter 会按域使用的 `JdbcTemplate` 对应数据源自动创建独立 `DataSourceTransactionManager`，无需手工声明事务管理器；不同域消费线程互不阻塞，状态与指标按域隔离。覆盖表名时 `MirrorDefinition.ddl` 脚本里仍写默认表名，starter 用脚本中的表定义创建/补列到覆盖后的表。

### 11.4 场景：替换默认消息日志

默认回调在每批结束后打印条数与消息 ID，单条明细只在 debug 输出。需要接入审计、链路或自定义格式时注册自己的 `ConsumeLogCallback` Bean（完整示例见上文第 7 节），注意：

- 只实现 `onReceived` 即可，`onBatch` 是接口默认方法；需要批次日志时再覆盖。
- 回调在消费线程执行且多域共享同一个 Bean，必须线程安全、不能阻塞；同一条消息可能因重投再次回调。
- 只打印业务标识，禁止输出 payload 中的 L3/L4 敏感字段；回调异常会被捕获，不影响写入与位点提交。

### 11.5 场景：自定义健康检查与完整接管消费装配

- 替换健康检查项：注册名为 `dataSync` 的 `CompositeHealthContributor` Bean；默认健康检查项只在 `data-sync.consumer.health-enabled=true` 时创建且带 `@ConditionalOnMissingBean(name="dataSync")`。
- 完整接管：`DataSyncConsumers` Bean 带 `@ConditionalOnMissingBean`，高级场景可提供自己的实例。注意 `DataSyncConsumersFactory` 是包内实现（非公开扩展点），自行实现时必须保持 `status(domain)` / `statuses()` / `resume(domain)` 语义、实现 `SmartLifecycle` 启停，并自行承担消费循环、状态与指标注册；一般接入无需走到这一步。

### 11.6 消费端不可扩展的边界

- 默认写入器是通用 JDBC 写入器（`JdbcChangeWriter`）。跳过镜像写入或在落库后追加处理，使用公开的 `ChangeHandler`，不要依赖内部 `ChangeWriter`。自行写镜像表时不要绕过版本条件。
- 没有消费端死信表或人工重放 SPI；需要补数据时由生产端走全量重发。
- `ChangeHandler` 只提供单条/批处理回调，没有事务模板、收件箱或发送调度；可靠通知使用独立模块。
- 消费组自动提交、起始位点（`earliest`）、String 反序列化器与 `max.poll.records` 由 starter 固定，不能通过 `kafka-properties` 覆盖。
- 线协议编解码由 `EnvelopeCodec` 固定，不能替换为业务 `ObjectMapper`；需要新字段时按线协议兼容规则追加字段。
- `DataSyncConsumers` 提供 `resume(domain)`，但没有消费端死信表或自动跳过失败消息的能力。
