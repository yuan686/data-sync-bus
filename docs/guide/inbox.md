# Inbox 与 Notification Intent

可靠通知模块把「事件是否已被业务接受」与「外部渠道是否发送成功」拆成两张表：`bus_notification_inbox` 与 `bus_notification_intent`。理解它们各自解决什么问题，是正确使用通知 Starter 的关键。

::: tip 核心要点
- **两张表分工**：Inbox 记录「业务已接受过哪些事件」（防重），Intent 记录「外部动作推进到哪一步」（状态机）。
- **防重在事务内**：唯一键 `(subscriber, domain, event_id)` 冲突即跳过；业务写入、Inbox、Intent 同一事务原子生效。
- **发送与消费解耦**：`NotificationHandler` 只登记动作，独立线程按 Intent 状态机调度 `NotificationSender`，不阻塞消费分区。
- **四类结果严格区分**：`DELIVERED` / `RETRYABLE` / `PERMANENT` / `UNKNOWN`；结果不明绝不自动重发，等人工对账。
- **幂等键不变**：重试时 `intentId` 保持不变，适配器应把它映射为渠道幂等键。
:::

## 1. 为什么只依赖 Kafka Offset 不够

Kafka 的 `commitSync` 发生在业务数据库事务提交**之后**。如果数据库事务提交成功而 Offset 提交失败，同一事件会被再次消费。对于写镜像表，可以用 `aggregate_version` 条件写入抵御重复；但对发送通知、写业务流水这类动作，重复执行会产生真实的外部副作用。

即使把 Offset 与数据库放在同一事务里，也还有 Rebalance、位点重置、手动重放与灾备恢复带来的重复消费。**因此需要持久化消费事件身份**：Inbox 用唯一键 `(subscriber, domain, event_id)` 记录每个订阅已经接受过的事件，让重复入站在业务代码执行之前就被挡住。

## 2. Inbox 事务收件箱

![Inbox 入站事务链路](../public/diagrams/inbox-transaction.svg)

`NotificationEventProcessor.upsertBatch()` 对批内**每条事件开启一个独立本地事务**（`NotificationInboxStore.transaction()` 基于 `DataSourceTransactionManager`），事务内顺序为：

1. `store.claim(subscription.name(), domain, eventId)` 插入 `bus_notification_inbox`；唯一键冲突（`DuplicateKeyException`）直接返回，不调用 `NotificationHandler`；
2. 若 `include-backfill=false`（默认）且事件来自 `source=REPUBLISH` 或 `op=SNAPSHOT`，直接返回——Inbox 行仍提交，表示「已登记为跳过」；
3. 调用 `NotificationHandler.handle(change, actions)`，业务可写自己的通知表并调用 `actions.enqueue(NotificationAction)` 登记外部动作；`action.key()` 在同一事件内不可重复，重复会回滚整个事务；
4. 若登记了动作，`store.enqueue(...)` 一次批量插入 `bus_notification_intent`，`status = PENDING`，`payload_json` 为序列化后的动作载荷；
5. 事务提交：业务表写入、Inbox 行、Intent 行**原子生效**；任一步抛异常则三者一起回滚，等待 Kafka 重投。

唯一键 `(subscriber, domain, event_id)` 使用大小写敏感排序规则（`ascii_bin` / `utf8mb4_bin`），订阅名来自 `NotificationSubscription.name()`。**订阅名是稳定身份，改名等同于新建订阅，会重新处理历史事件。**

位点提交仍由复用消费内核 `ConsumerWorker` 在整批 `upsertBatch` 成功后执行 `commitSync`；若提交失败，重投事件会被 Inbox 挡住。重试耗尽时同样暂停分区并保留位点，通过 `NotificationRuntime.resumeConsumer(订阅名)` 恢复。

**保留期必须谨慎**：源码不提供任何 Inbox 自动清理或 TTL。Inbox 的保留窗口必须覆盖 Kafka 保留期、位点重置与灾备回溯范围；过早清理会导致历史事件重新进入处理器。

## 3. 为什么需要 Notification Intent

Inbox 解决了「业务处理不重复」，但外部渠道（短信、邮件、App Push）的调用仍有三个无法在 Kafka 消费线程内解决的问题：

1. **外部服务慢或不可用**：在消费线程里同步调用会阻塞整个分区，甚至触发 `max.poll.interval.ms` 超时与 Rebalance；
2. **结果不确定**：网络超时或解析失败时，系统无法知道渠道是否已受理，立即重发可能造成重复短信；
3. **顺序与补偿**：同一用户/订单的多条通知可能需要按顺序发送，失败后需要明确的重试、对账与人工处置入口。

因此 `NotificationHandler` 只负责在事务内登记 `NotificationAction`，由独立的 `NotificationIntentDispatcher` 线程（默认 1 个，最多 64）按数据库状态机调度 `NotificationSender` 发送。这一层**不需要 Redis 分布式锁**：并发领取由 `markInflight` 乐观条件与 `claim_token` 围栏保证，顺序由排序键的 SQL 阻塞实现。

`NotificationAction` 包含 `key`（事件内唯一）、`channel`（最长 64）、`orderingKey`（可选，最长 128）与 `payload`（框架不解释，由渠道适配器使用）。`NotificationTask` 把 `intentId` 传给 `NotificationSender`，**重试时 `intentId` 不变**，适配器应将其映射为渠道幂等键。

## 4. 发送结果分类与 Unknown

`DeliveryResult` 是 sealed interface，仅四类结果：

| 结果 | 含义 | Dispatcher 处理 |
|---|---|---|
| `Delivered(receipt)` | 外部渠道**已受理** | 置 `SENT`，记录 `receipt`（截断 255）。**不等于用户已收到或已读** |
| `RetryableFailure(reason)` | 明确未受理、可重试 | 有预算置 `RETRY_WAIT` 并按指数退避；预算耗尽置 `FAILED` |
| `PermanentFailure(reason)` | 明确失败、不可重试 | 置 `FAILED` |
| `Unknown(reason)` | 无法判断是否已受理 | 仅当 `sender.supportsIdempotentRetry() == true` 且有预算时置 `RETRY_WAIT`；否则立即置 `UNKNOWN`，**永不自动重发** |

渠道适配器 `sender.send()` 抛 `RuntimeException` 或返回 `null`，统一转换为 `Unknown`，而不是 `RetryableFailure`。这是刻意的保守策略：

```text
渠道已受理请求 ──▶ 响应超时 / 连接断开 ──▶ 本系统只看到 Unknown
                                            │
                                            ▼
                         若立即重发 ──▶ 用户可能收到两条重复短信
```

只有支持幂等重试的渠道（例如用 `intentId` 做幂等键且渠道侧保证去重）才允许对 `Unknown` 自动重试。所有 `NotificationSender` 的默认 `supportsIdempotentRetry()` 返回 `false`，适配器必须显式声明。

## 5. Notification Intent 状态机

![Notification Intent 状态机](../public/diagrams/notification-intent-state.svg)

![Notification Intent 外部发送流程](../public/diagrams/intent-external-send.svg)

`bus_notification_intent.status` 的 8 个真实状态（列无数据库 DEFAULT，由 INSERT 显式写 `PENDING`）：

| 迁移 | 触发条件 |
|---|---|
| → `PENDING` | Inbox 事务内 `enqueue` 登记动作 |
| `PENDING` / `RETRY_WAIT` → `SENDING` | `claimBatch` 每轮用一条反连接查询选中至多 `dispatch.batch-size`（默认 16）条 `next_attempt_time <= NOW(3) AND attempts < maxAttempts` 且排序键无阻塞的队头，再逐条按 `status + attempts` CAS 抢占（`attempts+1`、新 `claim_token`、`lease_until = NOW(3) + dispatch.lease`，默认 2 分钟）；抢占失败说明已被并发实例领取，直接跳过 |
| `SENDING` → `SENT` | `Delivered`；条件 `status='SENDING' AND claim_token=?`，记录 receipt、清 token/lease |
| `SENDING` → `RETRY_WAIT` | `RetryableFailure` 且未超预算；或幂等渠道 `Unknown` 且未超预算；计算 `next_attempt_time` |
| `SENDING` → `FAILED` | `PermanentFailure`；`RetryableFailure` 已超预算；渠道未注册 |
| `SENDING` → `UNKNOWN` | 非幂等渠道 `Unknown`；幂等渠道 `Unknown` 已超预算；适配器抛异常或返回 null |
| `SENDING` → `RETRY_WAIT` / `UNKNOWN`（回收） | `recoverExpired` 每轮扫描 `lease_until < NOW(3)` 的 `SENDING` 行（每轮最多 100）；幂等且有预算回 `RETRY_WAIT`，否则 `UNKNOWN`，**不调用渠道** |
| `RETRY_WAIT` → `UNKNOWN` / `FAILED`（收敛） | 调低 `dispatch.max-attempts` 后 `expireExhausted` 收敛历史 `RETRY_WAIT`；幂等渠道→`UNKNOWN`，其余→`FAILED`。每轮 `ORDER BY id LIMIT 100` 有界更新并循环至收敛完成，避免大表单条 UPDATE 长时间持锁 |
| `FAILED` / `UNKNOWN` → `RESOLVED` | 人工 `NotificationService.resolve(intentId)` |
| `PENDING` / `RETRY_WAIT` / `FAILED` → `CANCELLED` | 人工 `NotificationService.cancel(intentId)` |

所有完成态 UPDATE 都以 `status='SENDING' AND claim_token=?` 围栏，并要求影响行数为 1；否则记录「已失去租约或状态已变化，本次结果不覆盖数据库」，避免过期持有者覆盖新状态。更新遇 `PessimisticLockingFailureException` 最多立即重试 3 次。

`UNKNOWN` 不会自动降级为 `FAILED`；`resolve` 与 `cancel` 都**不发送消息，也不能反推用户是否已收到**。要重新通知需新建动作与意图。

## 6. 排序键与顺序边界

`NotificationAction.orderingKey` 用于串行化同一业务对象（如同一订单号）的通知。`claimBatch` SQL 的反连接条件为：同 `(subscriber, channel, ordering_key)` 且 `p.id < i.id` 的前序行若 `p.status NOT IN ('SENT', 'CANCELLED', 'RESOLVED') AND p.is_deleted = 0`，则阻塞后序行领取。

这意味着：

- `PENDING`、`SENDING`、`RETRY_WAIT`、`FAILED`、`UNKNOWN` **全部阻塞**同键后序，必须由人工 `resolve` / `cancel` 放行；
- `orderingKey = null` 的意图彼此不阻塞，可并行发送；
- 排序键**不保证跨 Kafka 分区的全局事件顺序**；入站多分区并发时入库顺序仍可能乱序，不能替代业务定序。

## 7. 人工处置与运维约束

`NotificationService` 提供 `status(intentId)`、`resolve(intentId)`、`cancel(intentId)`；框架不提供 HTTP 接口与鉴权，接入方需自行叠加权限、租户校验与审计日志。

| 场景 | 建议动作 |
|---|---|
| 非幂等渠道 `UNKNOWN` | 到渠道侧按 `intentId` / 业务单号对账；确认已受理则 `resolve`，确认未受理则 `cancel` 并新建动作重发 |
| 幂等渠道 `UNKNOWN` | 框架按退避重试至预算上限；仍不明则对账后 `resolve` |
| `FAILED` 阻塞同 `orderingKey` | 查因后 `resolve` 或 `cancel` 释放后序 |
| 数据清理 | 框架无自动清理；Inbox 保留期须覆盖 Kafka 保留期与重放窗口，Intent 表含业务载荷需自行脱敏与归档 |

## 8. 设计取舍

| 设计 | 收益 | 代价 |
|---|---|---|
| Inbox 与 Intent 分离 | 业务去重与外发不确定性独立演进；不阻塞 Kafka 消费 | 两张表、两套状态与人工处置流程 |
| 数据库租约 + token 而非 Redis 锁 | 通知模块无需 Redis，跨实例共享 MySQL 即可协作 | 数据库轮询与条件更新开销；`dispatch.poll-interval` 影响延迟 |
| Unknown 保守不重发 | 避免非幂等渠道重复骚扰用户 | 需人工对账与 resolve |
| orderingKey 阻塞式串行 | 无需复杂分布式排序即可保证同键已提交意图顺序 | 失败/结果不明会阻塞后序，必须及时处理 |

## 9. 源码映射

Java 路径相对 `data-sync-notification-spring-boot-starter/src/main/java/com/datasync/notification/`；SQL 相对该模块 `src/main/resources/`。

| 源码 | 职责 |
|---|---|
| `inbox/NotificationEventProcessor.java`、`inbox/NotificationInboxStore.java` | 逐事件事务接受（拦截器责任链可选）、Inbox 唯一键去重、Intent 批量登记 |
| `inbox/NotificationConsumerFactory.java`、`inbox/NotificationConsumers.java` | 订阅索引与冲突校验、入站 Worker 装配与恢复 |
| `delivery/NotificationIntentDispatcher.java` | 外发线程循环、批量领取、结果分类、退避、租约回收触发 |
| `delivery/NotificationIntentStore.java`、`delivery/NotificationIntentStatus.java` | 8 状态迁移 SQL、批量乐观领取与 token 围栏 |
| `delivery/NotificationSender.java`、`DeliveryResult.java`、`NotificationTask.java` | 渠道适配器接口（支持 Spring Bean 与 Java SPI 两种注册）与四类发送结果 |
| `delivery/MonitoringNotificationSender.java`、`NotificationSenderLoader.java` | 指标装饰器（Micrometer 计数与耗时）、SPI 发现 |
| `handler/NotificationEventInterceptor.java`、`NotificationEventChain.java` | 事件责任链扩展点：领取后、处理器前过滤/审计 |
| `runtime/NotificationRuntime.java`、`NotificationService.java` | 统一生命周期、状态查询与人工处置 |
| `META-INF/data-sync-notification/*.sql` | Inbox / Intent 建表与全部 SQL |

接入代码与配置见[可靠通知 Starter](/guide/notification)，扩展渠道见[扩展开发指南](/guide/extension)。
