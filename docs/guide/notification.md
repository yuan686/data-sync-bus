# 可靠通知 Starter

`data-sync-notification-spring-boot-starter` 是**可选的消费端模块**，用于把业务变更可靠地转换为站内通知、短信、邮件或推送。它不提供联系人、模板、频控、渠道路由和已读回执，也不承诺"精确一次"；它负责的是通知场景里最容易写错的部分：

- **事务一致性**：业务写入（通知表）与事件受理在同一数据库事务里提交，处理器抛异常时一起回滚，提交成功后才推进 Kafka 位点。
- **进程内与多实例防重**：每个事件按 `(订阅方, 数据域, event_id)` 写入收件箱，重复投递、位点提交失败和重启都不会再次调用处理器。
- **外部发送隔离**：远程渠道调用不在业务事务中执行，而是先登记为"通知意图"，提交后由独立执行器按租约领取、重试、分类结果。
- **结果归属**：区分"明确成功 / 可重试失败 / 永久失败 / 结果不明"，结果不明时不会擅自重发；支持人工确认（resolve）与取消（cancel）。
- **顺序保护**：同一订阅、渠道与 `orderingKey` 的已提交意图按数据库 ID 串行执行，前序失败会阻塞后序，人工处置后释放。

> 只做数据同步、或者只需对变更做幂等重算的消费端**不需要**引入本模块。普通 `ChangeHandler` 仍在核心消费端，见[消费端 Starter](/guide/consumer)。两者差异见本文第 9 节。

## 1. 引入依赖

```xml
<dependency>
    <groupId>io.github.yuan686</groupId>
    <artifactId>data-sync-notification-spring-boot-starter</artifactId>
    <version>1.0.4</version>
</dependency>
```

- 引入依赖即可，自动配置类 `DataSyncNotificationAutoConfiguration` 已注册。
- **只有注册了至少一个 `NotificationHandler` Bean 后才会读取数据源、建表并启动消费**；没有处理器时自动配置完全不生效，可放心引入依赖。
- 需要提供 Kafka 地址、一个业务 `DataSource` 与 JDBC 驱动。数据源为多个时通过 `data-sync.notification.data-source` 指定 Bean 名；只有唯一数据源时可省略。
- 外部发送使用数据库租约与状态推进，**不依赖 Redis**。
- Kafka 地址优先取 `data-sync.notification.bootstrap-servers`；为空时沿用 `data-sync.consumer.bootstrap-servers`。同时使用 `data-sync-consumer-spring-boot-starter` 时通知订阅还会继承 `data-sync.consumer.kafka-properties` 及同业务域的 `kafka-properties`，便于统一配置 SASL/SSL。

## 2. 按需要建表

| 接入方式 | 框架管理的表 | 接入方要写的业务代码 | 是否创建 `bus_notification_intent` |
|---|---|---|---|
| 站内信、待办等，直接写自己的通知表 | `bus_notification_inbox` 收件箱 | 写自己的通知表；失败抛异常 | 否 |
| 短信、邮件、推送等外部发送 | `bus_notification_inbox` + `bus_notification_intent` | 判断是否通知、收件人和内容；实现 `NotificationSender` | 是（仅当注册适配器且 `dispatch.enabled=true`） |
| 普通 `ChangeHandler` 回调 | 无 | 自行处理重复和补偿 | 否 |

- 只做站内通知时不会创建通知意图表；没有注册 `NotificationSender` 时也不启动外发线程。
- 表由框架管理，业务代码**不直接写** `bus_notification_inbox` 与 `bus_notification_intent`，也不需要自建 `event_id` 去重表。
- 表定义位于 `META-INF/data-sync-notification/001-inbox.sql`、`META-INF/data-sync-notification/002-intent.sql`。
- `data-sync.notification.schema-update` 默认 `true`，启动时只创建缺失表，不删除、不修改已有列。**生产建议设为 `false`**，由 DBA 在应用启动前按脚本顺序执行（有外部发送时执行 `001` 与 `002`）。

## 3. 快速上手：站内通知

站内信、待办、消息中心等直接写本地业务表，只需注册一个 `NotificationHandler`：

```java
@Bean
NotificationHandler<ExampleProduct> productNotice(JdbcTemplate jdbc) {
    return NotificationHandler.of(
            NotificationSubscription.of("product-notice", ExampleProduct.PRODUCT),
            (change, actions) -> {
                if (change.getOp() != Operation.CREATE) {
                    return;
                }
                jdbc.update("INSERT INTO app_notice (event_id, title) VALUES (?, ?)",
                        change.getEventId(), change.getPayload().getName());
            });
}
```

要点：

- `NotificationSubscription.of(name, domain)` 中 `name` 是**稳定订阅名**（字母、数字、`.`、`_`、`-`，首字符为字母或数字，最长 96 个字符）。它写入收件箱，升级、改 topic 或换实例都必须保持不变。
- 处理器签名固定为 `(Change<P>, NotificationActions)`，通过 `NotificationHandler.of(...)` 创建；需要自定义 `isDeleted(P)` 逻辑时可实现接口。
- 框架使用自身的 `TransactionTemplate` 开启事务：先占用收件箱，再调用处理器，最后提交，提交成功后才推进 Kafka 位点。处理器抛异常时，业务写入、收件箱和本次登记的动作**一起回滚**。
- 处理器应使用**与模块相同的 `DataSource`** 的数据库访问组件（如注入同一个 `JdbcTemplate`），这样业务写入才会加入框架事务；若用独立数据源，无法保证原子性。
- 处理器可能因为事务失败而再次进入，但**已提交的事件不会再次调用**。重复投递、位点提交失败和重启都由收件箱挡住。
- **不要**在这个处理器里调用短信、推送等远程服务：会把外部副作用带进一个可能回滚的数据库事务，也会因失败阻塞整个分区。需要外部发送请用下一节。

### 3.1 全量回填的处理

`data-sync.notification.include-backfill` 默认 `false`：`source=REPUBLISH` 或 `op=SNAPSHOT` 的事件在进入处理器前会被收件箱登记为"已跳过"，**不产生通知**，避免全量回填历史数据时给用户群发。需要为回填生成通知时显式开启，或在订阅级用 `subscriptions.<name>.include-backfill` 覆盖（`true`/`false`）。

## 4. 快速上手：外部通知

外部通知拆成"登记动作 → 提交事务 → 执行器发送"两步，处理器只负责决定"通知谁、发什么"。

### 4.1 在处理器中登记动作

```java
@Bean
NotificationHandler<ExampleProduct> productSms(SmsTemplate templates) {
    return NotificationHandler.of(
            NotificationSubscription.of("product-sms", ExampleProduct.PRODUCT),
            (change, actions) -> {
                if (change.getOp() != Operation.CREATE) {
                    return;
                }
                // 返回值是稳定的意图 ID；需要人工处置时，应和业务记录在同一事务内保存
                String intentId = actions.enqueue(new NotificationAction(
                        "owner-sms", "sms", "recipient:" + change.getPayload().getOwnerId(),
                        templates.productCreated(change.getPayload())));
            });
}
```

`NotificationAction` 的字段与约束：

| 字段 | 说明 |
|---|---|
| `key` | 动作在本事件内的唯一键，大小写敏感；同一事件内重复会回滚整个业务事务 |
| `channel` | 渠道名，必须与某个 `NotificationSender.channel()` 匹配；非空且最多 64 个字符，支持 Unicode，升级中应保持稳定 |
| `orderingKey` | 排序键。为空表示独立发送；指定时同一订阅、渠道和排序键按已提交意图的数据库 ID 串行执行 |
| `payload` | 发送内容（JSON 可序列化对象），框架序列化为 `payloadJson` 随意图保存 |

也可以使用 `NotificationAction.of(key, channel, payload)`（等价于 `orderingKey=null`）。一个事件可以登记多个动作，每个动作对应一条独立意图。`actions.enqueue(...)` 返回稳定的意图 ID（第一次重试前即可确定，重试时不变），事务回滚时该意图不存在；需要后续查询或人工处置时，请把它随同一事务的业务记录一起保存。

### 4.2 顺序保证的边界

框架只保证**领取后不并发越过**以及**失败阻塞**，不会重排上游事件：

- 同一 `orderingKey` 的意图若来自不同 Kafka 分区，或由多个实例并发处理入站事件，登记顺序本身就可能不同。
- 因此 `orderingKey` 不能替代业务层的事件定序；它保证的是"已提交的意图按 ID 顺序执行，前一个没有确定结果时后一个不会被领取"。
- 前序动作失败（`FAILED`）或结果不明（`UNKNOWN`）时，后序同键动作被挡住，直到人工 `resolve` 或 `cancel` 前序意图；不同键互不阻塞。

### 4.3 实现渠道适配器

```java
@Bean
NotificationSender smsSender(SmsClient client) {
    return new NotificationSender() {
        @Override
        public String channel() {
            return "sms";
        }

        @Override
        public boolean supportsIdempotentRetry() {
            return client.acceptsIdempotencyKey();
        }

        @Override
        public DeliveryResult send(NotificationTask task) {
            SmsContent content = SmsContent.fromJson(task.payloadJson());
            try {
                String receipt = client.send(task.intentId(), content);
                return DeliveryResult.delivered(receipt);
            } catch (RejectedBeforeSend e) {
                return DeliveryResult.retryable(e.getMessage());
            } catch (InvalidContent e) {
                return DeliveryResult.permanent(e.getMessage());
            } catch (RuntimeException e) {
                return DeliveryResult.unknown("渠道响应不明：" + e.getMessage());
            }
        }
    };
}
```

`NotificationSender` 的三个方法：

- `channel()`：渠道名，与动作的 `channel` 对应。
- `supportsIdempotentRetry()`：该渠道是否接受幂等键、允许在结果不明时安全重发。
- `send(NotificationTask task)`：执行一次发送。`NotificationTask` 包含 `intentId`、`channel`、`orderingKey`、`payloadJson`、`attempt`（第几次尝试）；`intentId` 在重试中保持不变，作为传给渠道的幂等键。

**结果分类必须严格按渠道真实语义**：

| 返回结果 | 含义 | 框架后续行为 |
|---|---|---|
| `DeliveryResult.delivered(receipt)` | 明确成功（渠道已受理，不代表用户已读） | 意图置 `SENT`，记录回执 |
| `DeliveryResult.retryable(reason)` | 明确**未发送**且可重试（限流、连接被拒等） | 置 `RETRY_WAIT`，按退避重试，达到上限后转 `FAILED` |
| `DeliveryResult.permanent(reason)` | 确定性业务拒绝（参数非法、权限不足等） | 置 `FAILED`，需人工处置或取消 |
| `DeliveryResult.unknown(reason)` | 超时、响应丢失等无法判断渠道是否受理 | 幂等渠道（`supportsIdempotentRetry=true`）继续重试直到上限，之后保留 `UNKNOWN`；非幂等渠道直接保留 `UNKNOWN` 等待人工确认 |
| 抛出异常 | 框架按"结果不明"处理 | 同上 |

注意：

- 适配器抛异常会被当作结果不明，**不要**通过抛出含义不明的异常来"让它重试"。
- 服务商幂等键通常有有效期，适配器还需保证在该有效期内重试是安全的。
- 适配器错误信息会写入数据库，避免把渠道密钥等敏感信息写进 `reason` 或 `payload`。

## 5. 配置

```yaml
data-sync:
  notification:
    bootstrap-servers: 127.0.0.1:9092   # 为空时沿用 data-sync.consumer.bootstrap-servers
    data-source: businessDataSource      # 多个数据源时必须显式指定 Bean 名
    schema-update: false                 # 生产建议 false，由版本化脚本建表
    batch-size: 100                      # 单次拉取条数；每个事件单独事务接受
    max-attempts: 8                      # 入站事件事务失败的最大尝试次数，耗尽暂停分区
    retry-backoff-max: 30s               # 入站失败退避上限
    alert-after-failures: 5              # 连续失败告警阈值
    include-backfill: false              # 全量回填只登记跳过，不交给处理器
    subscriptions:
      product-notice:                    # 订阅名与 NotificationSubscription.name 对应
        enabled: true
        # topic: bus.v1.example-product  # 默认 bus.v1.{domain}
        # group-id: demo.notification.product-notice
        auto-offset-reset: latest        # 新消费组起点，仅 earliest / latest
        # include-backfill: false        # 覆盖公共 include-backfill
    dispatch:
      enabled: true                      # 有无 NotificationSender 且开启时才启动外发线程
      threads: 2                         # 并发发送线程数 1~64
      poll-interval: 1s
      lease: 2m                          # 发送租约，必须大于一次渠道调用的最长耗时
      max-attempts: 8                    # 单条意图连续失败尝试上限
      retry-base-delay: 3s               # 可重试失败的基础退避
      retry-max-delay: 5m                # 最大退避
```

### 5.1 配置项说明

| 配置 | 默认值 | 说明 |
|---|---|---|
| `data-sync.notification.enabled` | `true` | 总开关（自动配置上的 `data-sync.notification.enabled` 条件） |
| `bootstrap-servers` | 空 | 为空时沿用 `data-sync.consumer.bootstrap-servers` |
| `data-source` | 空 | 指定持久化收件箱/意图的 DataSource Bean 名；未配置时要求容器中恰好一个 `DataSource`，否则启动失败 |
| `schema-update` | `true` | 只建缺失表，不删不改已有列；生产建议 `false` |
| `batch-size` | `100` | 1 ~ 1000；每批每个事件单独事务 |
| `max-attempts` | `8` | 1 ~ 100；入站事件失败重试上限，耗尽后暂停该分区 |
| `retry-backoff-max` | `30s` | 入站重试的最大退避 |
| `alert-after-failures` | `5` | 连续失败达到阈值输出告警日志 |
| `include-backfill` | `false` | 是否把 `source=REPUBLISH` 或 `op=SNAPSHOT` 交给处理器 |
| `subscriptions.<name>.enabled` | `true` | 关闭某个订阅 |
| `subscriptions.<name>.topic` | `bus.v1.{domain}` | 覆盖订阅消费的 topic |
| `subscriptions.<name>.group-id` | `{spring.application.name}.notification.{name}` | 覆盖消费组；每个通知订阅必须使用**独立消费组**，与镜像同步组隔离 |
| `subscriptions.<name>.auto-offset-reset` | `latest` | 新消费组起点，仅支持 `earliest` / `latest`；已提交位点优先 |
| `subscriptions.<name>.include-backfill` | 空 | 覆盖公共 `include-backfill` |
| `dispatch.enabled` | `true` | 是否启动外发执行器；无 `NotificationSender` 时不启动 |
| `dispatch.threads` | `1` | 1 ~ 64；发件线程数 |
| `dispatch.poll-interval` | `1s` | 空闲轮询间隔，不得小于 10ms |
| `dispatch.lease` | `2m` | 发送租约，必须大于渠道调用超时；到期未归还由其他实例回收 |
| `dispatch.max-attempts` | `8` | 1 ~ 100；调低后历史 `RETRY_WAIT` 若已达新上限会在下次调度时收敛 |
| `dispatch.retry-base-delay` | `1s` | 可重试失败基础退避，不得为负 |
| `dispatch.retry-max-delay` | `5m` | 最大退避，不得小于基础退避 |

### 5.2 启动校验

启动时会校验并在不合法时抛 `IllegalStateException` 导致应用启动失败：

- `batch-size` 不在 1~1000。
- `dispatch.threads` 不在 1~64、`dispatch.max-attempts` 不在 1~100。
- `dispatch.poll-interval` 小于 10ms、`dispatch.lease` 小于 1ms、退避配置不合法。
- 存在多个 `DataSource` 且未配置 `data-source`。
- 启用的多个订阅配置成相同的 Kafka 地址、topic 与 group-id；重复的订阅名、group 与 topic 组合会被拒绝。
- `auto-offset-reset` 不是 `earliest` / `latest`；`subscriptions.<name>` 与处理器声明的订阅名无法匹配等（由 `NotificationConsumerFactory` 校验）。

## 6. 机制原理

### 6.1 整体流程

```text
Kafka(bus.v1.{domain})
   │
   ▼ 通知消费线程（每个订阅一个）
NotificationEventProcessor：每个事件单独开启 TransactionTemplate
   │
   ├─ INSERT 收件箱 (subscriber, domain, event_id) ──已存在──▶ 跳过（重复投递，视为成功）
   │
   ▼ 首次接受
NotificationHandler.handle(change, actions)
   ├─ 写业务表（站内通知等）
   └─ actions.enqueue(...) ──▶ 批量插入 bus_notification_intent（PENDING）
   │
   ▼ 提交事务
   ├─ 异常：业务写入、收件箱、意图全部回滚，按退避重试直到耗尽暂停订阅
   └─ 成功：commitSync Kafka 位点

已提交的意图（PENDING）
   │
   ▼ NotificationIntentDispatcher：按租约领取（同 orderingKey 前序未完成时不领取）
NotificationSender.send(NotificationTask)
   │
   ├─ delivered ──────────────▶ SENT
   ├─ retryable ──────────────▶ RETRY_WAIT（退避后重试至上限 → FAILED）
   ├─ permanent ──────────────▶ FAILED（等待人工 resolve/cancel）
   └─ unknown / 抛异常 ───────▶ 幂等渠道重试至上限后 UNKNOWN；非幂等渠道直接 UNKNOWN
```

### 6.2 入站事务与收件箱

- 每个 Kafka 事件单独开启一个事务：先用 `INSERT` 抢占收件箱唯一键 `(subscriber, domain, event_id)`；唯一键冲突说明该事件已被接受，直接跳过并视为成功。
- 抢占成功后调用 `NotificationHandler.handle(change, actions)`；处理器里对业务表的写入与 `actions.enqueue(...)` 登记的意图批量插入都加入同一事务。
- 事务提交成功后才调用 `commitSync` 推进 Kafka 位点；位点提交失败导致的重复投递在下次进入时被收件箱挡住。
- 事务内任何异常（包括处理器抛异常、动作 key 重复、意图插入失败）会回滚**全部**内容，然后按 `retry-backoff-max` 做指数退避重试；连续失败达到 `max-attempts` 后标记该订阅暂停，不再拉取，需通过 `NotificationRuntime.resumeConsumer(订阅名)` 恢复。
- 连续失败达到 `alert-after-failures` 输出告警日志。
- 收件箱记录不默认过期。其保留范围必须覆盖允许的重放范围（Kafka 保留期、人工重置位点、灾备恢复）；删除收件箱记录或重置到保留范围外会让同一事件再次进入处理器。生产需自行制定清理策略（见[运维手册](/guide/operations)）。

### 6.3 通知意图状态机

意图状态定义在 `NotificationIntentStatus`：

| 状态 | 含义 | 可流转到 |
|---|---|---|
| `PENDING` | 已随业务事务提交，等待执行器领取 | `SENDING`、`CANCELLED` |
| `SENDING` | 已被某个实例领取并持有租约（`claim_token` + 租约到期时间） | `SENT`、`RETRY_WAIT`、`UNKNOWN`、`PENDING`（租约过期回收） |
| `RETRY_WAIT` | 可重试失败，等待退避时间到达后被重新领取 | `SENDING`、`FAILED`、`UNKNOWN`（幂等渠道耗尽）、`CANCELLED`、`RESOLVED` |
| `SENT` | 渠道明确受理，记录回执 | 终态 |
| `FAILED` | 确定性拒绝或非幂等渠道重试耗尽 | `RESOLVED`、`CANCELLED`（仅未发送的失败） |
| `UNKNOWN` | 结果不明且无法安全自动重发 | `RESOLVED` |
| `CANCELLED` | 人工取消，未发送 | 终态 |
| `RESOLVED` | 人工确认已处理（不发送） | 终态 |

补充规则：

- `resolve` 只对 `FAILED` / `UNKNOWN` 生效，将其置 `RESOLVED` 并释放同 `orderingKey` 后续动作；**不会发送消息**，也不会反推此前是否已送达。
- `cancel` 只取消 `PENDING` / `RETRY_WAIT` / `FAILED` 中尚未发送的意图；`SENDING` 与 `UNKNOWN` 需先对账再用 `resolve`。取消后同排序键后续动作继续。
- 要再给用户发一条通知，应生成新的动作/意图，而不是重置旧意图；旧意图的幂等键和成功记录是审计边界。
- 调低 `dispatch.max-attempts` 后，已处于 `RETRY_WAIT` 的历史意图若已达新上限，会在下次调度时收敛：幂等渠道转 `UNKNOWN`，其余转 `FAILED`。
- 租约过期且预算耗尽的意图同样按幂等渠道转 `UNKNOWN`、其他转 `FAILED` 处理。

### 6.4 执行器领取、租约与重试

- `NotificationIntentDispatcher` 启动 `dispatch.threads` 个线程，按 `poll-interval` 轮询。每次领取使用 `NotificationIntentStore.claim`：在事务中查询"到期的 `PENDING` / 到期重试的 `RETRY_WAIT`"，并对同 `(subscriber, channel, ordering_key)` 的已提交前序意图做反连接，**只有该意图是排序键下最靠前且前序全部已成功/已取消/已确认时才可领取**；通过 `LIMIT 1 ... FOR UPDATE OF i SKIP LOCKED` 避免多实例争抢，更新为 `SENDING` 并写入 `claim_token` 与租约到期时间。
- 发送完成或失败后按结果更新状态；发送结果只由持有 `claim_token` 的领取者写入。
- 租约用于崩溃恢复：实例在 `SENDING` 状态下宕机，租约到期后其他实例通过 `recoverExpired` 回收；因为不知道渠道是否已受理，回收后与 `unknown` 同样处理（幂等渠道可重试，非幂等渠道按结果不明保留）。
- 重试退避从 `retry-base-delay` 指数增长到 `retry-max-delay`。
- 所有渠道调用都不在数据库事务中持锁执行，避免渠道耗时拖住业务事务。

### 6.5 观测与生命周期入口

- 每个通知订阅注册指标，前缀 `data-sync.notification.{订阅名}`：`lag`、`consecutive_failures`、`caught_up`、`suspended`、`retries`、`suspensions`、`e2e_latency`、`messages{source}`（具体名称与消费端一致，见[消费端 Starter 观测章节](/guide/consumer)）。
- `NotificationRuntime` 是模块统一生命周期（`SmartLifecycle`）：
  - `consumerStatuses()`：返回各订阅的 `SyncStatus`（键为订阅名），用于查看是否暂停、积压、追平。
  - `resumeConsumer(name)`：恢复因入站事务重试耗尽而暂停的订阅，修复数据库或处理器根因后调用；没有暂停中的订阅时返回 `false`。
  - `notifications()`：外部通知启用时返回 `NotificationService`，否则为 `null`。`NotificationService` 提供 `status(intentId)`、`resolve(intentId)`、`cancel(intentId)`。
- `resumeConsumer` 只恢复入站消费；外部通知发送由意图表独立重试，不占用 Kafka 分区，无需也不能通过它恢复。
- 应用应将 `NotificationService` 挂到自己的鉴权、租户校验与审计接口之后，不要直接暴露为无鉴权 HTTP 接口。

## 7. 功能扩展

### 7.1 自定义渠道适配器

为每个渠道实现一个 `NotificationSender` Bean 即可，无需修改框架：

- 多渠道各自声明不同的 `channel()`，动作按 `channel` 路由到对应适配器。
- 同一渠道多个适配器实例会启动多个发送线程；如需按渠道分组调整并发，可拆成多个 `channel`（如 `sms`、`sms-marketing`）。
- 若渠道提供原生模板 ID 与变量，`payloadJson` 可只保存模板 ID 和变量，由适配器在发送时填充，避免把敏感内容长期存库。
- 需要统一签名、鉴权、重试预算等，可在适配器内部封装 SDK 客户端，框架只负责租约与状态推进。

### 7.2 多渠道与多动作

一个处理器可对同一事件登记多个动作（如站内信 + 短信 + 站内推送），`key` 唯一；不同 `channel` 和不同 `orderingKey` 互不阻塞。需要"同一用户先发短信再推送"时，给两个动作相同的 `orderingKey`，前一个成功或人工确认后后一个才会被领取。

### 7.3 多个订阅、多业务域

- 一个业务域可被多个订阅（不同 `NotificationSubscription.name`）分别消费，各自独立消费组与收件箱数据，互不影响；例如 `product-notice` 写站内信、`product-sms` 发短信。
- 一个应用也可注册多个域的订阅；每组用 `subscriptions.<name>.topic/group-id` 精确覆盖。
- 同一订阅名**不可用于两套不同的业务处理**；要让同一事件重新进入一套新的处理，使用新订阅名（旧收件箱记录不会命中新订阅）。
- 多个实例同时部署同一组订阅是安全的：它们共享消费组和收件箱，一个事件只被接受一次。

### 7.4 覆盖配置

- 修改订阅起点：`auto-offset-reset: earliest`（仅对新消费组生效，已提交位点优先）。
- 为单个订阅开启回填通知：`subscriptions.<name>.include-backfill: true`。
- 临时禁用某个订阅：`subscriptions.<name>.enabled: false`（不启动该订阅的消费线程，收件箱数据保留）。

### 7.5 不可扩展的边界

- 收件箱、意图表结构与状态机由框架管理，接入方不应直接改表或绕过 `NotificationService` 改状态；手工改状态可能破坏排序与审计。
- 框架不做意图自动清理、不做 payload 脱敏，也不提供渠道 SDK、模板、频控、收件人解析、已读回执。意图表保存发送 payload、结果摘要与回执，属于**业务数据**不是日志，接入方需按数据最小化决定 payload 内容，设置审计访问、保留期与删除作业，并避免把渠道密钥写入 payload 或适配器错误信息。
- 不支持在同一订阅上进行跨 Kafka 分区的事件重排；需要严格顺序请让上游按业务键分区。
- 不保证精确一次投递：框架保证的是"不重复进入处理器"和"结果不明不擅自重发"，渠道侧仍可能重复或遗漏，需结合业务补偿。

## 8. 与上游数据域的关系

- 通知订阅消费的是现有业务变更 topic 与 `Change<P>`，载荷类型 `P` 来自对应的 `DomainKey<P>`。通知模块不改变生产端协议与主题命名。
- 如果只想用本地站内通知而不建镜像表，生产端与通知端仍只需要该域的 `DomainKey` 与载荷类；消费端不必为该域声明 `MirrorDefinition`。
- 带有 `Operation.DELETE` 的事件可通过 `NotificationHandler.isDeleted(P)` 或 `change.isDeleted()` 判断逻辑删除；物理 `DELETE` 始终为已删除。
- 框架不把整行快照或伪造数据行当作通用事件总线；轻量业务事件发布请使用生产端的 `BusinessEventPublisher`（见[生产端 Starter](/guide/producer)），不要为了通知而同步整表快照。

## 9. 与普通 `ChangeHandler` 的对比与迁移

| 维度 | `ChangeHandler`（核心消费端） | `NotificationHandler`（可靠通知） |
|---|---|---|
| 去重 | 无本地去重，按"至少一次"调用 | 收件箱按 `(订阅,域,event_id)` 去重，已提交事件不再调用 |
| 事务 | 无框架事务包裹处理器 | 框架事务包裹处理器，业务写入与受理一致，失败整体回滚 |
| 外部发送 | 处理器内同步调用；失败占住分区、整批重试可能重复调用已成功的处理器 | 登记为意图，事务外由执行器发送，有重试、租约、结果分类与人工处置 |
| 全量回填 | 默认同样进入处理器 | 默认登记跳过，可用 `include-backfill` 开启 |
| 适用场景 | 幂等重算、可接受重复的轻量回调、日志 | 站内信、短信、推送等需要一致性与可观测发送状态的业务 |

迁移步骤：

1. 为原 `ChangeHandler` 对应的域和通知逻辑注册新的 `NotificationHandler`，使用**新的订阅名**与**新的消费组**（默认 `{spring.application.name}.notification.{name}`）。
2. 部署新版本，确认通知订阅已追平且意图发送正常。
3. **停用旧消费组中的通知逻辑**（移除旧 `ChangeHandler` 或关闭对应域/逻辑），避免两个消费组各发一次通知。
4. 若原 `ChangeHandler` 还承担镜像写入，可保留镜像写入的 `MirrorDefinition`，仅把通知部分迁走。

注意：迁移期间新旧两条链路可能同时消费同一事件，切换窗口内需要业务侧去重或短暂关闭旧链路。
