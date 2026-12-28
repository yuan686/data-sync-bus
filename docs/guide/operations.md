# 部署与运维

本页面向部署与运维人员：包括依赖准备、Kafka / 数据库 / Redis 要求、参数校准、告警与处置手册、升级回滚及上线检查清单。各组件的内部机制请参考[架构与设计原理](/guide/architecture)与各 Starter 章节。

## 1. 部署拓扑

### 1.1 单体模式（推荐起步）

生产服务同时承担"写业务数据 + 写 outbox + relay 投递"；消费服务承担"镜像同步 / 通知"。

```
┌──────────────────────────┐       ┌──────────────────────────┐
│ 业务服务（生产端）        │       │ 消费服务（消费端）        │
│  业务事务 + OutboxWriter  │──┐    │ MirrorDefinition /       │
│  RelayWorker（分片锁）    │  │    │ ChangeHandler /          │
│  Backfill / Cleanup       │  │    │ NotificationHandler      │
└──────────┬───────────────┘  │    └────────────┬─────────────┘
           │                  ▼                 │
           │            ┌──────────┐            │
           └───────────►│  MySQL   │◄───────────┘
                        └──────────┘
           │                  │                 │
           ▼                  ▼                 ▼
        Kafka ◄───────────────┴──────────────► Redis(Redisson，仅生产端 relay)
```

### 1.2 拆分模式

- **只写 outbox 的进程**：`bus.outbox.enabled=true`、`bus.enabled=false`，只写 outbox，不需要 Kafka / Redis。
- **独立 relay 进程**：`bus.enabled=true` + `bus.relay-domains` 指定要承担投递的域，需与写进程使用相同的 outbox 库、Kafka 与 Redis 配置，并拥有目标域的 `DataDomain`（ID 模式需要读取快照）。
- **消费与通知拆分**：镜像同步与可靠通知使用不同消费组，可分别部署、独立扩缩容；只做镜像的消费服务不需要通知模块。

### 1.3 多实例

- **生产端多实例**：同一域可部署多个实例，relay 通过 Redisson 分片锁 `bus:relay:{domain}:{shard}` 保证同一分片同一时刻只有一个投递者；每个实例都会启动所有分片的锁竞争，只有抢到锁的实例工作。多实例时 `bus.publisher.worker-id`（雪花机器号）**必须显式配置且唯一**，否则可能生成重复 `event_id`。
- **消费端多实例**：同一消费组内实例共享分区，每个分区只被一个实例处理；`concurrency` 是单个实例内的消费者线程数，增大后需要 topic 分区数足够。多实例建议保持相同配置。
- **通知多实例**：入站由 Kafka 消费组保证分区归属，收件箱防重；外发由数据库租约领取，`dispatch.threads` 为每实例的发件线程数，多实例同时启动安全。
- 多实例部署的公共要求：同一域的所有实例 `bus.domain-payload-modes`、`shardCount`、`topic` 必须一致；消费端 `batch-size`、`concurrency`、`group.instance.id` 等按组协调，避免实例配置漂移。

## 2. 依赖准备

### 2.1 数据库（MySQL 8）

- 生产端表：`bus_outbox`、`bus_aggregate_version`、`bus_dead_letter`、`bus_republish_batch`（脚本位于 `META-INF/data-sync/`，按 `002 → 001 → 004 → 005` 等顺序执行，以生产端文档为准）。生产建议 `bus.schema-update=false`，由 DBA 预先执行并版本化管理。
- 镜像表：由消费端 `MirrorDefinition.ddl` 描述；`schema-update=true`（默认）时启动创建缺失表/补缺列/索引，生产建议关闭后手工执行。
- 通知表：`bus_notification_inbox`、`bus_notification_intent`（`META-INF/data-sync-notification/001-inbox.sql`、`002-intent.sql`）。生产建议 `data-sync.notification.schema-update=false`。
- 事务隔离与锁：生产端使用 `SELECT ... FOR UPDATE SKIP LOCKED`，需要 MySQL 8.0+；消费端使用 `INSERT ... ON DUPLICATE KEY UPDATE`。长事务或锁等待会影响领取与写入，避免在业务事务内调用远程服务。
- 字符集/时区：时间字段以数据库时间函数（`NOW(3)`）推进，建议应用与数据库时区一致（`bus.republish.zone` 只影响回填窗口与 cron 计算）。
- 数据保留：
  - `bus_outbox` 已处理行按 `bus.cleanup.retain-days` 逻辑删除；需要物理归档时由 DBA 另建任务。
  - 死信处理记录按 `bus.cleanup.dead-retain-days`；回填批次按 `batch-retain-days`。
  - 收件箱默认不过期，保留范围必须覆盖 Kafka 保留期、人工重置位点与灾备恢复窗口（通常至少等于或长于 Kafka 保留期）。
  - 通知意图表属于业务数据，不会自动清理，需按审计与数据最小化要求制定清理与归档策略。

### 2.2 Kafka

- 生产端需要 `bootstrap.servers`；启用 SASL/SSL 时通过 `bus.kafka.properties` 传入（如 `security.protocol`、`sasl.mechanism`、`sasl.jaas.config`）。多个通知/消费端组件可使用各自的 `kafka-properties`。
- Topic 命名默认 `bus.v1.{domain}`，多域时 `bus.kafka.topic` 不生效，全部按域名推导。
- 分区数：消费端并发上限受分区数约束。建议为每个域设置足够分区（如 6~12），并保证同一聚合的变更落在同一分区（默认 key 为 `aggregateId`）。
- 若同时把 topic 作为长期回放来源（压缩日志），可配置 `cleanup.policy=compact` 或 `compact,delete`，配合保留期。库中 outbox 与 Kafka 的职责是：outbox 负责事务一致投递，Kafka 负责分发；需要长期回放时请单独规划 Kafka 保留或下游镜像表。
- Broker 的 `message.max.bytes` 与 Producer `max.request.size` 必须不小于域消息上限加 16 KiB 预留（默认单条上限 200 KiB）。
- 消费端起始位点为 `earliest`（新消费组从最早开始），`max.poll.records` 固定为 `batch-size`；不要通过 `kafka-properties` 覆盖保留项。

### 2.3 Redis（Redisson）

- 仅生产端完整模式需要，用于：分片锁 `bus:relay:{domain}:{shard}`（看门狗自动续期）、outbox 唤醒发布/订阅 `bus:outbox:{domain}`、回填锁 `bus:republish:{domain}`、清理锁 `bus:cleanup:{domain}`。
- 默认读取 `spring.data.redis.*` 自动创建 `RedissonClient`；已有 Redisson Bean 时直接复用。Redis 不可用会导致 relay 无法投递（outbox 堆积，恢复后自动继续）。
- 消费端与通知模块**不需要 Redis**。

### 2.4 网络与端口

- 生产端 relay 使用 Kafka 客户端与 Redis；消费端使用 Kafka；通知使用 Kafka 与数据库。
- 业务服务若需对外提供回填/死信 API，请放在内部管理网络或做鉴权，不要直接暴露给公网。

## 3. 参数校准

所有默认值都是可配置起点，上线前请结合 SLO、数据库容量与 Kafka 性能实测。

### 3.1 生产端投递超时与租约

关系约束（启动校验）：

- `bus.publisher.lease-ms ≥ delivery.timeout.ms + 5000`。默认 `delivery.timeout.ms=30000`、`lease-ms=45000`。
- `0 < renew-interval-ms < lease-ms / 2`，`renew-interval-ms < renew-stale-ms < lease-ms`。默认 `500 < 2000 < 45000`。
- 调大 `delivery.timeout.ms`（如跨地域、慢 Broker）时必须同步调大 `lease-ms`，否则行可能在发送完成前被回收导致重复发送。
- `stop-wait-ms`（默认 35000）是停机时等待在途发送完成的时间，应覆盖一次投递的最长耗时。

### 3.2 生产端批量与分片

| 参数 | 经验建议 |
|---|---|
| `bus.publisher.batch-size`（默认 500，最大 1000） | 吞吐不足可增大，但要评估单次事务持锁时间与数据库负载 |
| `bus.publisher.shard-count`（默认 8） | 多实例并发 relay 时每个分片同时只有一个实例工作；分片数决定理论并发上限。**上线后不要随意修改**：存在未完成 outbox 行时分片数变化会被拒绝；确需修改须先排空（`pending=0` 且无 `INFLIGHT`） |
| `bus.publisher.max-attempts`（默认 10） | 与 `base-backoff-ms`/`max-backoff-ms` 决定进入死前的总重试时长；临时故障时间窗长的场景可适当调大 |
| `bus.publisher.alert-pending-seconds`（默认 10） | 按可接受延迟设定；过小会产生噪声告警 |
| `bus.publisher.max-message-bytes`（默认 204800） | 与 `domain-max-message-bytes.<domain>`、Kafka 限制联动；单条过大应在业务侧裁剪载荷或改用 ID 模式 |

### 3.3 生产端回填

| 参数 | 经验建议 |
|---|---|
| `bus.republish.rate-per-second`（默认 50） | 回填对数据库与 Kafka 都有压力，从低值开始观察再上调 |
| `bus.republish.window-start/end`（默认 01:00~07:00） | 放在业务低峰；跨天用 start > end |
| `bus.republish.backpressure`（默认 5000） | REPUBLISH 未投递行达到该值暂停回填，防止堆积压垮 relay；与 relay 吞吐匹配 |
| `bus.republish.max-fail-count`（默认 3） | 连续失败达到后批次置 `FAILED`，需人工修复后处理 |
| `bus.republish.run-budget-ms`（默认 60000） | 单次 tick 时间预算，避免长占用调度线程 |
| `bus.republish.interval-days`（默认 30） | 定期回填间隔，按数据变更频率与下游补偿需求设定 |

### 3.4 消费端重试与轮询预算

关系约束（启动校验）：

- **最坏退避等待之和必须小于 `max.poll.interval.ms`（默认 300 秒）**，否则消费组会因超时触发 rebalance 并可能使位点提交失败。增大 `max-attempts` 或 `retry-backoff-max`（指数退避，默认上限 30 秒）时务必核算：约 `(max-attempts - 1) × retry-backoff-max`（实际上限受指数退避影响，但以最坏值评估）必须留有余量。
- `batch-size`（默认 500）与 `concurrency`（默认 1）决定单实例吞吐；`concurrency > 1` 时不可配置 `group.instance.id`，且 `rebuild=true` 时并发必须为 1。
- `max.poll.records` 固定为 `batch-size`；单批太大时处理时间变长，同样要核算轮询预算。
- 消费端默认 `max.poll.interval.ms=300000`，如确需提升重试时长，可通过 `kafka-properties` 增大该值（非保留项）并同步评估 rebalance 影响。
- 重试耗尽后分区会**暂停**而不是跳过：`SyncStatus.isSuspended()=true`，需修复根因后调用 `DataSyncConsumers.resume(domain)`。

### 3.5 通知模块

- 入站重试预算同消费端（`max-attempts` 默认 8、`retry-backoff-max` 默认 30 秒），同样受 `max.poll.interval.ms` 约束；`batch-size` 默认 100。
- 外发 `dispatch.lease`（默认 2 分钟）**必须大于一次渠道调用的最长耗时**（含超时与重试），否则租约到期后可能被其他实例重复领取；租约回收后按结果不明处理，幂等渠道可重发，非幂等渠道保留 `UNKNOWN`。
- `dispatch.max-attempts`（默认 8）与 `retry-base-delay`/`retry-max-delay` 决定可重试失败在自动重试窗口内的总时长。调整前评估历史 `RETRY_WAIT` 意图的收敛结果。
- `dispatch.threads`（默认 1）按渠道并发能力设定；多个渠道共享线程池。

### 3.6 清理任务

- `bus.cleanup.cron`（默认 `0 30 3 * * ?`）放在低峰，与回填窗口错开；`retain-days` 至少覆盖 Kafka 保留与可能的人工恢复窗口。
- 收件箱清理不要由数据库定时删除随意执行：清理前确认 Kafka 保留期与重置位点范围，避免已删除收件箱记录的事件被重新消费处理。

## 4. 监控与告警

### 4.1 指标清单

| 模块 | 指标 | 建议告警 |
|---|---|---|
| 生产端 | `{prefix}.outbox.pending{domain}`（默认前缀 `bus`） | 持续大于阈值或长时间不下降 |
| 生产端 | `{prefix}.outbox.lag.seconds{domain}` | 超过业务可接受延迟（与 `alert-pending-seconds` 呼应） |
| 生产端 | `{prefix}.outbox.dead{domain}` | 大于 0 即告警（进入死信） |
| 生产端 | `{prefix}.sent{domain}`、`{prefix}.retry{domain}`、`{prefix}.dead{domain}`（Counter） | `dead` 增长告警，`retry` 突增关注 |
| 消费端 | `data-sync.consumer.<domain>.lag` | 持续上升 |
| 消费端 | `.consecutive_failures` | ≥ `alert-after-failures` |
| 消费端 | `.suspended` | 为 1 时告警（分区已暂停） |
| 消费端 | `.caught_up` | 长时间为 0（追平慢） |
| 消费端 | `.retries`、`.suspensions` | 突增告警 |
| 消费端 | `.e2e_latency` | p99 超过 SLO |
| 消费端 | `.messages{source}` | 流量监控/断流检测 |
| 通知 | `data-sync.notification.<订阅名>.*` | 同消费端指标语义；另需监控意图表状态分布（`UNKNOWN`/`FAILED` 数量）与 `RETRY_WAIT` 长时间不收敛 |

自定义监控：

- 生产端死信条数也可直接查 `bus_dead_letter`（`replay_status=0`）。
- 通知意图：`SELECT status, COUNT(*) FROM bus_notification_intent GROUP BY status`；`UNKNOWN`、`FAILED` 持续增长需人工对账。
- 消费端健康检查：`data-sync.consumer.health-enabled=true` 后 `GET /actuator/health` 中 `dataSync` 组件。**不要放进存活检查**；未追平/暂停时状态为 DOWN。就绪检查也不会拦截经注册中心转发的调用，需在业务入口自行判断 `SyncStatus.isCaughtUp()`。

### 4.2 日志关键字

| 关键字 | 来源 | 含义 |
|---|---|---|
| 「总线告警」 | 生产端 `DeliveryMonitor`/relay/清理/回填/唤醒 | lag 超阈值、死信、重试次数达标、失租、租约回收、建批/清理失败、订阅断开 |
| 「数据同步 `<domain>`告警」 | 消费端 | 连续失败、重试耗尽暂停、消费线程异常 |
| 「数据同步 `<domain>` →」 | 消费端 | 正常推进（含每批条数） |
| 通知模块告警日志 | 通知入站 | 与消费端口径一致；外发失败以意图状态与 `result` 字段为准 |

建议将 ERROR 级别且包含以上关键字的日志集中采集并触发告警。

## 5. 故障与处置手册

### 5.1 outbox 积压（`outbox.pending` / `lag.seconds` 持续增长）

排查顺序：

1. relay 是否正常运行：检查应用日志「总线告警」、Redisson 是否可用（分片锁）、是否有多个实例争抢（正常）。
2. Kafka 是否可用、topic 是否存在、认证是否有效：relay 对可重试错误按退避重试，致命错误进入死信。
3. 数据库是否有长事务/锁等待（领取使用 `FOR UPDATE SKIP LOCKED`，通常不阻塞，但更新状态可能受锁影响）。
4. 单条消息是否超过长度上限或序列化异常：这类会被判为致命错误进入死信，查看 `bus_dead_letter` 与 `last_error`。
5. 若因 `outbox.pending` 中有大量因业务版本约束（聚合头阻塞、行级前置失败）无法投递的行，查看同聚合的队头行是否 `RETRY` 或 `INFLIGHT` 超时。

恢复后积压会自动消化；不需要手工改状态。

### 5.2 死信处理（`bus_dead_letter`）

死信出现在消息无法投递（致命错误或重试次数耗尽）时。处置流程：

1. 通过 `DeadLetterService.listPending(domain, limit)` 或 SQL 查询待处理死信与 `last_error`、载荷。
2. 判断根因：载荷/编码错误、下游消费端未就绪（topic 不存在等致命错误）、超过长度限制、业务数据问题。
3. 修复根因（如创建 topic、修正数据、调整配置）。
4. 调用 `DeadLetterService.replay(deadLetterId)` 重放：**保留原 `event_id`**，原 outbox 行存在时原地复位，被清理时按死信快照重建；`replay_status != 0` 不重复处理。
5. 无法修复的记录应标记并保留审计，不要直接物理删除死信表行（死信记录默认保留 `dead-retain-days` 天）。
6. 若频繁出现同一错误，评估是否应将错误分类为可重试，或从业务侧修正（配置只能调整重试次数/退避，不能改投递策略）。

注意：`DeadLetterService.replay` 只应由受鉴权的管理接口或运维任务触发；重建 outbox 行需要 `event_id` 为数字或配置了发号器，相关约束见[生产端 Starter](/guide/producer)。

### 5.3 消费端暂停（`suspended=1`）

触发条件：单条记录或批次连续失败达到 `max-attempts`，消费线程暂停相应分区。

1. 查看告警日志与 `SyncStatus.lastError`、`consecutiveFailures`。
2. 常见根因：镜像表缺列/类型不匹配、唯一键冲突、载荷结构变化导致反序列化失败、数据库连接或磁盘问题。
3. 修复数据库结构或代码问题；必要时回滚应用版本。
4. 调用 `DataSyncConsumers.resume(domain)` 恢复；修复后自动从暂停位置继续（位点未推进）。
5. 不要通过删表重启或强制跳过位点的方式绕过，会造成数据缺失。若确认某条消息无法处理，需与业务方评估后从 Kafka 侧跳过或修正数据后重放。

### 5.4 通知入站暂停

1. `NotificationRuntime.consumerStatuses()` 查看哪个订阅暂停及其状态（含 `lastError`）。
2. 常见根因：处理器抛异常（业务表约束、空指针、`actions.enqueue` 的 key 重复）、数据库不可用、收件箱表缺失。
3. 修复根因后调用 `NotificationRuntime.resumeConsumer(订阅名)`。
4. 外发失败不会导致入站暂停；外发问题见 5.5。

### 5.5 通知意图积压 / 失败 / 结果不明

1. 按状态查询：`SELECT status, COUNT(*) FROM bus_notification_intent GROUP BY status`。
2. `PENDING` 长期积压：检查执行器日志、`dispatch.enabled`、是否存在 `NotificationSender` Bean（没有适配器不会启动外发线程）。也检查前序排序键是否阻塞（同键前序 `FAILED`/`UNKNOWN` 会挡住后序）。
3. `RETRY_WAIT` 增多：渠道限流或不稳定，查看 `last_result`；退避达到 `retry-max-delay` 后持续重试直至 `dispatch.max-attempts`。
4. `FAILED`：确定性拒绝或非幂等渠道重试耗尽。人工确认后 `resolve(intentId)`，或确认未发送时 `cancel(intentId)`；需要重新通知应生成新的动作，而不是重置旧意图。
5. `UNKNOWN`：必须先对账渠道侧（按 `intentId` 查询渠道记录）确认是否受理；确认已处理调用 `resolve(intentId)`，确认未发送且不会发送再决定是否生成新动作；非幂等渠道框架不会自动重发。
6. `SENDING` 长时间不结束：检查执行器实例是否卡在渠道调用（租约 `dispatch.lease` 到期后会被其他实例回收）。

### 5.6 回填批次异常

- 批次 `FAILED`：`RepublishService.get(tenantId, query)` 或查 `bus_republish_batch` 的 `fail_count` 与错误信息；修复后重新发起回填或由业务方决定是否忽略该批次。
- 回填不推进：检查是否在夜间窗口外（`nightOnly` 批次窗口外为 `PAUSED`）、`backpressure` 是否因 REPUBLISH 未投递行过多触发暂停（等 relay 消化即可）、是否有其他实例持有回填锁。
- 回填与实时写入冲突：实时变更在回填后提交时会覆盖回填的旧版本（版本号更大），属于预期行为；不要同时手工写库。

### 5.7 清理任务异常

- 检查日志中的清理告警与锁持有情况；清理只做逻辑删除，可安全重跑。
- 若清理删除了仍被消费端依赖的 Kafka 消息之外的 outbox 行没有影响（消息已在 Kafka）；但回填批次、死信记录的保留期需满足审计要求。
- 物理清理与归档需另行实现。

### 5.8 Kafka 消费者组频繁 rebalance

- 检查消费批处理耗时是否接近 `max.poll.interval.ms`（单批提交一次位点）；适当减小 `batch-size` 或增大 `max.poll.interval.ms`。
- 检查实例是否频繁重启/OOM；`concurrency > 1` 时不要使用静态成员 `group.instance.id`。
- 大量 rebalance 会造成重复处理，消费端写入具备版本幂等性，通知由收件箱防重。

## 6. 上线、升级与回滚

### 6.1 首次上线顺序

1. DBA 执行生产端 outbox 表脚本（生产关闭 `bus.schema-update`）。
2. 创建 Kafka topic（分区数、副本数、保留策略按规划）；配置 Broker `message.max.bytes`。
3. 部署消费端并确认镜像表结构（生产关闭 `schema-update`）或执行商业 DDL；确认 `DataSyncConsumers.status(domain).isCaughtUp()`。
4. 部署生产端，配置 `bus.enabled=true`、`bus.domain(s)`、Kafka、Redis、`worker-id`；先在低流量或灰度实例验证 outbox 正常投递（`pending` 归零、`sent` 增长）。
5. 如需通知，再执行通知表脚本并部署通知模块（先确保有 `NotificationHandler`，需要外发时再注册 `NotificationSender`）。
6. 上线前完成一次回填演练（小范围）与死信重放演练。

### 6.2 版本升级

- 以"先消费端、后生产端"升级线协议解读方；协议为 v2 信封且忽略未知字段，新增字段对旧消费端兼容。
- 载荷类新增字段保持可选；不要删除或改义已有字段。
- 通知订阅名、镜像消费组、域名称保持不变；升级应用不改变防重标识。
- 升级后检查应用启动校验是否通过（配置约束在启动时严格校验）。
- `docs/api` 与示例接口变动不影响运行时，但请同步更新。

### 6.3 回滚

- 消费端回滚：确认回滚版本能反序列化新版本产生的事件（新增字段被忽略即可）；若载荷有不兼容变更，需先回滚生产端写入或双写兼容。
- 生产端回滚：outbox 中未投递行由旧版本 relay 继续投递；避免回滚到分片数或投递模式不同的版本。
- 通知模块回滚：已提交的意图由旧版本执行器继续处理；不要通过回滚来撤销已发送的通知。

## 7. 生产上线检查清单

- [ ] 数据库：生产端/镜像表/通知表 DDL 已由版本化脚本执行，`schema-update` 已按需关闭。
- [ ] Kafka：topic 命名符合 `bus.v1.{domain}`、分区数满足并发、保留期明确、认证配置完整、消息上限足够。
- [ ] Redis：高可用、密码/网络连通、内存策略不影响锁与 pub/sub。
- [ ] 生产端：`worker-id` 每实例唯一；`lease-ms ≥ delivery.timeout.ms + 5000`；分片数上线后不再变更；`bus.relay-domains` 符合拆分预期。
- [ ] 消费端：`max-attempts`/`retry-backoff-max` 预算小于 `max.poll.interval.ms`；消费组唯一；健康检查与告警已接入；`resume` 入口已暴露给运维。
- [ ] 通知：仅在有处理器时启用；订阅名/消费组稳定；外发租约大于渠道超时；`NotificationService` 挂鉴权；意图与收件箱保留策略已定义。
- [ ] 监控告警：outbox pending/lag/dead、消费端 lag/suspended/caught_up、通知意图状态分布均已配置。
- [ ] 运维手册：死信重放、消费恢复、通知确认/取消、回填发起流程已交接到值班同学。
