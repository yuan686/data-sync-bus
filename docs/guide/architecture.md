# 架构概览

本页建立全局视角：系统由哪些角色组成、一条变更如何端到端流转、事务边界画在哪里、交付语义是什么。具体机制的「为什么这样设计」与完整异常路径拆分为五篇原理专题，见文末[深入原理](#深入原理)。

## 核心原理一览

整个总线由六个关键机制支撑，先记住每条「一句话核心」，再进入各专题看完整推理：

| # | 机制 | 一句话核心 | 深入阅读 |
|---|---|---|---|
| 1 | 同事务 Outbox | 业务表、版本行、事件行**同库同事务原子提交**，回滚不留消息、提交不丢事件 | [Outbox 与版本](/guide/outbox) |
| 2 | `aggregate_version` 版本流 | 同聚合版本单调递增；写入前按主键**升序加锁**防死锁，队头约束保证不乱序发送 | 同上 |
| 3 | Relay 分片 + 租约 | `aggregateId` 定分片 → Redisson 锁互斥 → 行租约 + `claim_token` 防旧持有者回写 → 退避重试 / 死信 | [Relay 投递机制](/guide/relay) |
| 4 | 消费端条件 UPSERT | `aggregate_version >= 本地版本` 才写入，重复与乱序被挡在写库之前 | [消费端幂等](/guide/consumer-internals) |
| 5 | 事务 Inbox | `(subscriber, domain, event_id)` 唯一键在**业务代码执行前**挡住重复入站 | [Inbox 与 Intent](/guide/inbox) |
| 6 | 通知 Intent 状态机 | 外部发送与 Kafka 消费解耦；结果分为可重试、永久失败与结果不明，不明的绝不自动重发 | 同上 |

## 1. 总体架构

![总体架构原理图](../public/diagrams/architecture-overview.svg)

图中角色与箭头含义：

| 角色 | 职责 | 边界 |
|---|---|---|
| 业务服务（生产端） | 在业务事务中写业务表，同时通过 `ChangePublisher` / `ChangeRecorder` 登记 Outbox，并递增 `bus_aggregate_version` | 业务表、`bus_outbox`、`bus_aggregate_version` 同库同事务 |
| Relay 后台线程 | 竞争分片锁、领取 Outbox 行、建立数据库行租约、发送 Kafka、按结果推进状态 | 与业务事务解耦；通过数据库与 Redis 协作 |
| Kafka | 以 `aggregateId` 为 key 承载 v2 信封，默认 topic `bus.v1.{domain}` | 不参与数据库事务 |
| 消费服务 | 独立消费组订阅 topic，要么按 `aggregate_version` 幂等写镜像表，要么通过 `ChangeHandler` / `NotificationHandler` 处理 | DB 写入成功后再同步提交 Offset，两者非原子 |

正常路径与失败路径在后续专题中分别展开；所有跨系统边界均按「可能重复」设计，消费端承担幂等职责。

## 2. 模块划分与依赖方向

![Maven 模块依赖方向](../public/diagrams/module-dependencies.svg)

- `data-sync-common`：无 Spring 自动配置，定义 `DomainKey<P>`、v2 信封 `MessageEnvelope<P>`、`EnvelopeCodec`、枚举与重发 DTO。
- `data-sync-producer-spring-boot-starter`：自动装配 `OutboxAutoConfiguration`、`ProducerAutoConfiguration`、`DisabledBusAutoConfiguration`（见 `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`）。
- `data-sync-consumer-spring-boot-starter`：仅当域 `enabled=true` 时创建消费 Worker；提供镜像写入与自定义处理两条路径。
- `data-sync-notification-spring-boot-starter`：仅在容器存在 `NotificationHandler` Bean 时装配，复用消费内核。

生产端与消费端互不依赖；通知模块依赖消费端内核。各模块包级职责索引见下表，便于按类名定位源码。

| 模块 | 包 | 关键类型 |
|---|---|---|
| producer | `config` | `SyncProperties`、`OutboxAutoConfiguration`、`ProducerAutoConfiguration`、`DomainComponentsFactory`、`DomainScheduler`、`DomainRegistry`、`ProducerSchemaInitializer` |
| producer | `outbox` / `domain` | `ChangePublisher`、`ChangeRecorder`、`BusinessEventPublisher`、`OutboxWriter`、`AggregateVersionLocker`、`OutboxNotification`、`DataDomain`、`TenantDataDomain` |
| producer | `delivery` | `RelayWorker`、`RelayStateService`、`LeaseHold`、`MessageDispatcher`、`EnvelopeFactory`、`IdSnapshotHydrator`、`BackoffPolicy`、`DeadLetterService` |
| producer | `republish` / `cleanup` | `RepublishService`、`BackfillExecutor`、`BackfillPageWriter`、`RealtimeOverrideTracker`、`OutboxCleaner` |
| consumer | `runtime` / `mirror` | `ConsumerWorker`、`ConsumerFactory`、`RetryPolicy`、`CatchUpTracker`、`MirrorDefinition`、`JdbcChangeWriter`、`BatchLatest`、`SnapshotFiller` |
| consumer | `change` / `monitoring` | `ChangeHandler`、`ChangeWriter`、`ConsumeLogCallback`、`SyncStatus`、`SyncHealthIndicator`、`SyncMeters` |
| notification | `handler` / `inbox` | `NotificationHandler`、`NotificationAction`、`NotificationEventProcessor`、`NotificationInboxStore`、`NotificationConsumerFactory` |
| notification | `delivery` / `runtime` | `NotificationSender`、`DeliveryResult`、`NotificationIntentDispatcher`、`NotificationIntentStore`、`NotificationRuntime`、`NotificationService` |

## 3. 端到端数据流转

![一条业务事务驱动的完整链路](../public/diagrams/home-flow.svg)

1. 业务方法开启数据库事务，写业务表并调用 `ChangePublisher.publish(...)`；`OutboxWriter` 按主键升序锁 `bus_aggregate_version`、递增版本、写 `bus_outbox`。
2. 事务提交；`OutboxNotification.afterCommit()` 先唤醒本进程 `WakeupSignal`，再经 Redisson `RTopic` 广播域名，其它实例的 Relay 线程随之被唤醒。
3. Relay 按分片竞争 Redisson 锁，用单条反连接 SQL 领取同聚合最小未完成版本，条件更新为 `INFLIGHT` 并写入 `claim_token`、`lease_until`。
4. `MessageDispatcher` 组装 v2 信封（`key = aggregateId`）发送 Kafka，等待 Future 期间由 `LeaseHold` 续租；返回后按 token 条件回写 `SENT`、`RETRY` 或 `DEAD`。
5. 下游消费 Worker 拉取整批消息，在单个数据库事务内完成版本条件 UPSERT（或调用 `ChangeHandler`），成功后再 `commitSync` 位点。
6. 需要可靠通知时，`NotificationEventProcessor` 在同一事务内插入 Inbox、执行 `NotificationHandler` 并登记 `bus_notification_intent`；外发线程独立读取意图表调用 `NotificationSender`。

## 4. 关键设计权衡

| 设计 | 解决的问题 | 付出的代价 |
|---|---|---|
| Outbox + Relay | 消除业务库与 Kafka 的双写不一致 | 增加一次数据库写入与轮询/唤醒延迟；可能重复投递 |
| 同聚合队头约束 | 避免旧版本越过未完成版本发送 | 队头处于重试或发送中时会挡住同聚合后续版本；进入死信后不再阻塞（不影响其它聚合） |
| Redisson 分片锁 + 数据库行租约 | 多实例互斥且防止失去处理权的旧持有者回写 | 依赖 Redis 可用性；数据库扫描与条件更新带来额外负载 |
| 消费端版本条件写入 | 无需消费端 Inbox 即可抵御重复与乱序 | 要求 `aggregate_version` 单调递增；相等版本视为可覆盖 |
| Inbox + Intent 分离 | 业务去重与外部发送不确定性解耦 | 额外两张表与人工处置流程；渠道无幂等能力时结果不明不能自动重发 |

## 5. 交付语义与设计边界

必须严格区分以下事件，它们**不是**同一件事：

```text
数据库事务提交 ──▶ Outbox 持久化 ──▶ Kafka 发送成功
                                          │
                                          ▼
                                   Kafka 消费成功 ──▶ 镜像写入成功 ──▶ Offset 提交成功
                                                                          │
                                                                          ▼
                                              Inbox 登记 ──▶ 通知渠道受理 ──▶ 用户实际收到 / 已读
```

| 概念 | 本项目中的实际含义 |
|---|---|
| At-least-once Delivery | Relay 可能在发送成功但回写失败后重投；Kafka 也可能向消费者重复投递 |
| Idempotent Consumer | 消费端以 `aggregate_version >= COALESCE(aggregate_version, 0)` 条件写入；可靠通知以 `(subscriber, domain, event_id)` 唯一键去重 |
| Effectively-once Processing | 「至少一次投递 + 幂等消费」带来的业务结果等价一次，不等于协议层 exactly-once |
| Exactly-once Semantics | 本仓库**不提供**跨数据库、Kafka 与外部渠道的端到端 exactly-once |

其它明确边界：

- **不是通知中心**：不内置短信、邮件、App Push、站内信 SDK，也不负责联系人解析、模板与频控。
- **消息是业务聚合快照**：不是任意通知文本；删除事件的 payload 是 `{}`，镜像表执行逻辑删除。
- **仅 MySQL（最低 5.7.8+）**：SQL 使用 `ON DUPLICATE KEY UPDATE`、`VALUES(col)`、`NOW(3)`、`information_schema`（均为 5.7 支持项）；不适配 PostgreSQL 等。
- **只做逻辑清理**：`OutboxCleaner` 仅设 `is_deleted=1`，物理归档由运维负责。
- **无 HTTP 管理接口**：死信重放、手动回填与通知人工处置均通过库 API 暴露，鉴权由接入服务负责。

## 深入原理

按主题阅读，每篇均包含「问题 → 设计动机 → 替代方案 → 实现 → 执行流程 → 故障恢复 → 设计取舍 → 源码映射」：

- [Transactional Outbox 与 aggregate_version](/guide/outbox)：双写问题、PAYLOAD/ID 取舍、版本锁与快照读取
- [Relay 投递机制](/guide/relay)：分片、Redisson 锁、数据库行租约、续租、领取 SQL、状态机与故障恢复
- [全量回填与实时协同](/guide/backfill)：三级游标、夜间窗口、背压、与实时事件的版本协同
- [消费端幂等与恢复](/guide/consumer-internals)：线程模型、批次折叠、条件 UPSERT、位点、暂停与 Rebalance
- [Inbox 与 Notification Intent](/guide/inbox)：事务收件箱、外部发送状态机、Unknown 与人工处置

接入步骤与完整配置见[生产端 Starter](/guide/producer)、[消费端 Starter](/guide/consumer)、[可靠通知 Starter](/guide/notification)；部署与排障见[部署与运维](/guide/operations)。
