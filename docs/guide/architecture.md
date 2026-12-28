# 架构与设计原理

本页从系统视角说明 `data-sync-bus` 的组件划分、核心链路、状态机与一致性保证。各模块的接入示例与配置参考见对应模块页面。

## 1. 总体架构

```text
                         ┌──────────────────────────── 生产端服务（业务库 + 可选 Redis） ───────────────────────────┐
业务请求 ──▶ 业务 Service  │ 业务表写入 + ChangePublisher / ChangeRecorder / BusinessEventPublisher 在同一事务       │
                         │   ├─ beforeCommit：锁 bus_aggregate_version 行，version+1；PAYLOAD 读快照写 bus_outbox   │
                         │   └─ afterCommit：进程内唤醒 + Redisson 发布 bus:outbox:{domain}                          │
                         │                                                                                         │
                         │ RelayWorker（每分片 1 线程，默认 8 分片）                                                  │
                         │   分片锁 bus:relay:{domain}:{shard} → 领取 PENDING/RETRY 行（SKIP LOCKED，同聚合队头）       │
                         │   ID 模式先用 DataDomain.loadSnapshot 补全快照 → Producer.send(key=aggregateId) → flush   │
                         │   成功 SENT / 可重试 RETRY(退避) / 不可重试或超限 DEAD(+bus_dead_letter)                    │
                         │                                                                                         │
                         │ 调度器：每秒监控+回填 tick、每 5 秒回收过期租约；cron 定期建批 / 逻辑清理                     │
                         └───────────────────────────────────────────┬─────────────────────────────────────────────┘
                                                                     │ Kafka topic bus.v1.{domain}
                                                                     │ key = aggregateId
                  ┌──────────────────────────────────────────────────┼──────────────────────────────────────────────┐
                  ▼                                                  ▼                                              ▼
   消费组 A：数据同步（MirrorDefinition）              消费组 B：自定义回调（ChangeHandler）          消费组 C：可靠通知（NotificationHandler）
   ConsumerWorker 单线程/消费者                         ConsumerWorker（复用同一消费内核）             独立订阅组 + 事务收件箱 bus_notification_inbox
   解析信封 → Change → 按批折叠                         解析信封 → Change → 业务回调                   事务内写业务/站内通知表 + 登记通知意图
   按 aggregate_version 条件 UPSERT 镜像表             不落镜像表；重复/回填由业务负责               提交成功才提交 Kafka 位点
   写库成功 commitSync；失败退避重试、耗尽暂停          失败退避重试、耗尽暂停                        通知意图表驱动外发线程（逐条租约领取、渠道适配器、重试与结果归属）
```

## 2. 模块与包职责

### 2.1 `data-sync-common`

公共契约包，不包含运行时框架装配：

| 包 | 关键类型 | 职责 |
|---|---|---|
| `com.datasync.common.domain` | `DomainKey<P>` | 数据域名称与快照类型的唯一标识，校验域名并推导默认 topic `bus.v1.{domain}` |
| `com.datasync.common.envelope` | `MessageEnvelope<P>`、`EnvelopeCodec`、`Operation`、`ChangeSource`、`PayloadMode` | 线协议 v2 信封、稳定 JSON 编解码、枚举与投递模式 |
| `com.datasync.common.republish` | `RepublishRequest`、`RepublishQuery`、`RepublishBatchView` | 重发 DTO（不含 HTTP 路径与鉴权） |
| `com.datasync.common.support` | `BusConstants`、`Batches`、`Backoffs`、`Texts`、`SqlTexts`、`Validations`、`EnumValues` | 公共常量与纯函数工具（分批、退避、文本/标识符校验等） |

### 2.2 `data-sync-producer-spring-boot-starter`

| 包 | 关键类型 | 职责 |
|---|---|---|
| `config` | `OutboxAutoConfiguration`、`ProducerAutoConfiguration`、`DisabledBusAutoConfiguration`、`SyncProperties`、`DomainComponentsFactory`、`DomainComponents`、`DomainRegistry`、`ProducerLifecycle`、`DomainScheduler`、`ProducerSchemaInitializer`、`BusRedissonClients`、`MapperXmlRegistrar` | 自动装配、配置校验、按域创建运行时组件、建表、生命周期与调度 |
| `outbox` | `ChangePublisher`、`ChangeRecorder`、`BusinessEventPublisher`、`OutboxWriter`、`AggregateVersionLocker`、`OutboxStore`、`OutboxNotification`、`WakeupSignal`、`RetryMark` | 事务内登记变更、合并、版本锁与 outbox 写入、提交后唤醒 |
| `domain` | `DataDomain<P>`、`TenantDataDomain<P>`、`TenantSnapshotReader<P>`、`DomainRegistry`、`DomainSnapshots`、`DomainGuard` | 数据域读取契约（按主键读快照、回填遍历）与启动校验 |
| `delivery` | `RelayWorker`、`RelayStateService`、`MessageDispatcher`、`EnvelopeFactory`、`IdSnapshotHydrator`、`LeaseHold`、`BackoffPolicy`、`DeadLetterService`、`DeliveryMetrics` | 分片 relay、领取与状态推进、Kafka 发送与结果分类、ID 回查、重试退避、死信与指标 |
| `republish` | `RepublishService`、`BackfillExecutor`、`BackfillPageWriter`、`RealtimeOverrideTracker`、`RepublishMapper`、`BatchStatus` | 手动/定期回填批次、游标推进、夜间窗口、速率与背压控制 |
| `cleanup` | `OutboxCleaner` | 按保留窗口逻辑清理 outbox / 死信 / 历史批次 |
| `monitoring` | `DeliveryMonitor` | 刷新 outbox 指标并输出「总线告警」日志 |
| `mapper` / `entity` | MyBatis Mapper 与实体 | 绑定数据表的 SQL 访问 |
| `support` | `SnowflakeIdGenerator`、`Transactions`、`TraceContext`、`BusinessException`、`NotFoundException` | 雪花发号器、事务检查、MDC traceId 捕获、异常与参数校验 |

### 2.3 `data-sync-consumer-spring-boot-starter`

| 包 | 关键类型 | 职责 |
|---|---|---|
| `config` | `DataSyncConsumerAutoConfiguration`、`DataSyncConsumerProperties`、`DataSyncConsumersFactory`、`MirrorSchemaInitializer` | 自动装配、配置合并与校验、按域创建消费者、镜像表建表补列 |
| `runtime` | `ConsumerWorker`、`DataSyncConsumers`、`ConsumerFactory`、`ConsumerProperties`、`RetryPolicy`、`CatchUpTracker` | Kafka 消费循环、启停与恢复入口、Kafka 配置固定项、退避重试策略、追平判定 |
| `change` | `Change<P>`、`ChangeHandler<P>`、`ChangeWriter<P>`、`ConsumeLogCallback`、`ConsumedMessage`、`ConsumedBatch` | 解析后的不可变变更、自定义处理入口、写入器抽象、消息日志回调 |
| `mirror` | `MirrorDefinition<P>`、`JdbcChangeWriter<P,C>`、`BatchLatest`、`SnapshotFiller<P>`、`SnapshotLoader<P>` | 镜像表定义、版本条件 UPSERT、同批折叠、消费端 ID 模式回查 |
| `monitoring` | `SyncStatus`、`AggregateSyncStatus`、`SyncMetrics`、`SyncMeters`、`SyncHealthIndicator` | 追平/失败/暂停状态、Micrometer 指标、健康检查 |

### 2.4 `data-sync-notification-spring-boot-starter`

| 包 | 关键类型 | 职责 |
|---|---|---|
| `config` | `DataSyncNotificationAutoConfiguration`、`DataSyncNotificationProperties` | 仅在存在 `NotificationHandler` Bean 时装配，校验参数与数据源 |
| `handler` | `NotificationHandler<P>`、`NotificationSubscription<P>`、`NotificationAction`、`NotificationActions` | 业务处理入口、稳定订阅身份、待发送动作与登记回调 |
| `inbox` | `NotificationEventProcessor`、`NotificationInboxStore`、`NotificationConsumerFactory`、`NotificationConsumers`、`NotificationSchema` | 逐事件事务接受、收件箱与意图批量写入、通知订阅消费线程 |
| `delivery` | `NotificationSender`、`DeliveryResult`、`NotificationTask`、`NotificationIntentDispatcher`、`NotificationIntentStore`、`NotificationIntentStatus` | 渠道适配器 SPI、通知意图状态机与领取、执行器线程循环、租约回收 |
| `runtime` | `NotificationRuntime`、`NotificationService` | 统一生命周期、恢复与状态、意图查询与人工处置 |

## 3. 生产端写入链路

### 3.1 PAYLOAD 模式事务时序

```text
业务线程                          Spring 事务同步              OutboxWriter / 数据库
   │                                  │                              │
   ├─ @Transactional 开始              │                              │
   ├─ 写业务表（UPDATE/INSERT）         │                              │
   ├─ publisher.publish(domain,tenant,ids,op)
   │     └─ 校验真实事务；按主键升序去重分批
   │     └─ 事务内调用 DataDomain.loadSnapshot(ids)，缺行则抛 BusinessException
   ├─ recorder.recordReload(...)       │                              │
   │     └─ 绑定事务资源 Buffer；登记 beforeCommit 同步回调             │
   ├─ （可多次 publish/record，合并到同一 Buffer）                       │
   │                                  │                              │
   │                          beforeCommit                          │
   │                                  ├─ 按主键升序 ensureRows + FOR UPDATE 锁 bus_aggregate_version
   │                                  ├─ incrementVersions 取得每个聚合新版本（version+1）
   │                                  ├─ PAYLOAD：锁后重新读取最终快照（本事务内可见未提交修改）
   │                                  ├─ 生成雪花 ID 作为 outbox.id 与 event_id
   │                                  ├─ shard = floorMod(aggregateId, shardCount)
   │                                  ├─ INSERT bus_outbox（status=0，schema_version=2）
   │                                  └─ 按 tenant 分组（同聚合 tenant 必须一致，否则抛错）
   ├─ 事务提交成功                     │                              │
   │                          afterCommit：进程内 WakeupSignal + Redisson 发布 bus:outbox:{domain}
   ├─ 返回业务结果                     │                              │
   │                                  │                              │
   └─ 事务回滚：Buffer 解除绑定，不写 outbox、不发送唤醒
```

关键实现：

- **Buffer 使用 `TransactionSynchronizationManager` 绑定资源**，同一事务中对同一 `(domain, aggregateId)` 的多次登记在 `beforeCommit` 合并为一条 outbox。合并规则：最后一次操作为 `DELETE` 则为 `DELETE`；否则包含 `CREATE` 为 `CREATE`；其余为 `UPDATE`。
- **版本锁顺序固定**：主键去重升序、每批 500 个（`BusConstants.CHUNK_SIZE`），并发事务以相同顺序锁版本行，降低死锁概率。
- **删除事件**：`DELETE` 的 payload 序列化为空对象 `{}`，不要求业务行仍存在；PAYLOAD 模式下合并后为 `DELETE` 的聚合会跳过快照读取。
- **ID 模式**：`beforeCommit` 不读取快照，`payload_json` 写入 `{}`，`schema_version=3`；事务提交后 relay 领取时再回查。即使 `ChangeRecorder.record(..., snapshot)` 传入了显式快照，ID 模式事务内也不会写入它。
- **大小限制**：PAYLOAD 模式在锁版本前校验快照 UTF-8 字节数不超过该域的消息上限（默认 200 KiB，`bus.domain-max-message-bytes.<domain>` 可按域覆盖），超限在业务事务内抛 `BusinessException`，避免超限行入库后才进入死信。

### 3.2 业务事件（无快照）路径

`BusinessEventPublisher` 用于发布没有业务行对应、也不按聚合合并的通用业务事件：

- 域必须在 `bus.domain(s)` 中配置且使用 `PAYLOAD` 模式；
- 每次调用写一条独立 outbox，`op=UPDATE`、`source=CHANGE`，`eventKey` 映射为信封 `aggregateId`（同时是 Kafka key）；
- 返回的 `eventId` 即 outbox 主键；事件类型约定放在 payload 内（如 `type` 字段），协议不单独定义；
- 并发事务的调用先后不等于提交先后，严格业务定序需在载荷中携带业务序号。

### 3.3 唤醒机制

`OutboxNotification` 在事务提交后做两件事：

1. 设置进程内 `WakeupSignal`，让本机该域 relay 线程立刻从等待中返回；
2. 通过 Redisson `RTopic`（默认 `bus:outbox:{domain}`，可用 `bus.publisher.notify-topic` 覆盖）异步发布域名广播，通知其它实例。

广播失败只记录告警，不影响业务事务；relay 线程在 `WakeupSignal.await(scanIntervalMs)` 上最多等待一个扫描周期（默认 1 秒），因此**唤醒丢失只影响时延，不影响正确性**。`OutboxNotification` 同时监听 Redis 订阅状态，订阅断开时输出「总线告警」。

## 4. Relay 投递机制

### 4.1 分片与锁

- 每个数据域按 `shardCount`（默认 8）分成若干分片，`shard = Math.floorMod(aggregateId, shardCount)`。
- 每个分片一个线程（线程名 `bus-relay-{domain}`），循环尝试获取 Redisson 锁 `bus:relay:{domain}:{shard}`（看门狗自动续期，`leaseTime=-1`）。
- 只有获得分片锁的实例才能处理该分片，多实例天然互斥，无需选主。未抢到锁时等待唤醒信号与扫描周期后重试。
- 分片数是集群内同域的固定拓扑：启动时 `DomainComponents.start()` 检查未完成 outbox 是否存在与当前 `shardCount` 不一致的分片，存在则拒绝启动，禁止在途修改分片数。

### 4.2 领取规则

`RelayStateService.claim` 在单个事务内完成「筛选 → 标记 INFLIGHT」：

```sql
-- 简化后的语义（完整 SQL 见 OutboxMapper.xml）
SELECT o.*
FROM bus_outbox o
LEFT JOIN bus_outbox earlier
  ON earlier.domain = o.domain
 AND earlier.aggregate_id = o.aggregate_id
 AND earlier.aggregate_version < o.aggregate_version
 AND earlier.is_deleted = 0
 AND earlier.status IN (0, 4, 5)
WHERE o.domain = ? AND o.shard = ?
  AND o.is_deleted = 0
  AND o.next_attempt_at <= NOW(3)
  AND earlier.id IS NULL                      -- 只允许同聚合最小未完成版本（队头）
  AND (...tier 条件...)
ORDER BY o.aggregate_id, o.aggregate_version, o.id
LIMIT ? FOR UPDATE OF o SKIP LOCKED
```

- **同聚合队头**：通过 `LEFT JOIN ... IS NULL` 反连接，只领取同聚合中版本最小且未完成的行；队头发送成功后下一版本才可领取。旧事件阻塞时，其后续版本不会越过。
- **三级领取优先级**（`CLAIM_MAX_TIER = 3`）：
  1. tier 1：重试/回收行（`status=5` 或 `status=0 且 attempts>0`）；
  2. tier 2：首次投递的实时变更（`status=0, attempts=0, source=CHANGE`）；
  3. tier 3：首次投递的回填事件（`status=0, attempts=0, source=REPUBLISH`）。
  高优先级有可领取行时不会低优先级领取，避免回填挤占实时链路。
- 领取后在同一事务内以随机 `claim_token` 批量标记 `status=4 (INFLIGHT)`，`lease_until = NOW(3) + leaseMs`（数据库时钟）。若实际更新行数与领取行数不一致则抛错回滚重试。
- 事务遇到 `PessimisticLockingFailureException`（死锁）时立即重试，最多 3 次。

### 4.3 租约与续租

- 行租约 `leaseMs` 默认 45 秒，必须不小于 Kafka `delivery.timeout.ms + 5000ms`；启动校验强制该约束。
- `LeaseHold` 在发送前、提交批次期间、等待每条 Kafka future 期间按 `renewIntervalMs`（默认 500ms）续租；续租只在数据库时间仍有效、token 匹配时更新 `lease_until`。
- 续租时若数据库返回 0 行或连续失败超过 `renewStaleMs`（默认 2 秒），判定已失租（`stillHeld() == false`）：本轮**不回写任何状态**，避免一个已被回收的行被旧持有者覆盖。
- 调度器每 5 秒调用 `RelayWorker.sweepExpired`，把过期 INFLIGHT（`lease_until < NOW(3)`）回收为 `PENDING(0)` 并清空 token/lease，兜底线程崩溃或进程被杀的场景。

### 4.4 发送与结果分类

`MessageDispatcher` 负责把 outbox 行组装成信封并批量发送：

1. `EnvelopeFactory` 组装 `MessageEnvelope`，`EnvelopeCodec.write` 序列化；信封 UTF-8 字节数超过单域消息上限或组装异常 → 直接归入**不可重试**（`fatal`）。
2. `Producer.send(new ProducerRecord<>(topic, aggregateId, value))` 异步提交整批，随后 `flush()`；提交与等待期间穿插续租回调。
3. 逐条 `future.get` 收集结果：
   - 成功 → `sent`；
   - 超时、网络抖动、Broker 暂不可用、可重试的 Kafka 异常 → `retryable`；
   - `RecordTooLargeException`、`SerializationException`、`IllegalArgumentException`、`UnknownTopicOrPartitionException`、`InvalidTopicException`、`TopicAuthorizationException` → **不可重试**（`fatal`）。
4. `RelayWorker` 在 `stillHeld()` 为真时回写状态：

| 结果 | 状态变化 | 说明 |
|---|---|---|
| 成功 | `status=1 (SENT)`、`is_deleted=1`、`sent_time=NOW(3)`、清空租约 | 同事务更新，行数不足回滚 |
| 可重试且未超限 | `status=5 (RETRY)`、`attempts+1`、`next_attempt_at=NOW(3)+delay` | `delay = min(base·2^(attempts-1), max) ± jitter`，`attempts` 为本次失败后的累计尝试次数 |
| 可重试但 `attempts > maxAttempts` | 转死信：同事务写 `bus_dead_letter` + outbox 置 `status=3 (DEAD)`、`is_deleted=1` | 保留原 `event_id` 与完整 payload |
| 不可重试 | 直接转死信 | 输出「总线告警」ERROR 日志 |

- 重试退避由 `BackoffPolicy` 计算：`raw = min(base·2^(attempts-1), max)`，再叠加 `[-jitterRatio, +jitterRatio]` 的均匀抖动，结果不小于 0；默认 `base=1000ms`、`max=30000ms`、`jitter=0.2`。
- 重试行因 `next_attempt_at` 未到期不可领取，不阻塞同聚合或同分片其它行（但会阻塞同聚合更高版本，保证顺序）。
- 投递为 **at-least-once**：发送成功但状态回写失败（失租、进程崩溃、数据库异常）时，该行保持或恢复为待投递，之后可能重复发送。消费端幂等是链路正确性的必要组成部分。

### 4.5 ID 模式回查

`IdSnapshotHydrator` 只在该域 `payloadMode=ID` 时生效：

- `DELETE` 行不查库，直接进入发送阶段（payload 为空对象）；
- 其余行按主键 `distinct` 后调用该域 `DataDomain.loadSnapshot`，批量回填完整快照后再组装信封；
- 回查抛异常或返回缺行时，这些行归为**可重试失败**，不会把 `{}` 当作有效快照投递；
- 回查成功得到的完整快照写入 outbox 行的内存对象并用于生成信封，outbox 的 `schema_version` 仍保持 3（标记该行来源），**Kafka 信封的 `schemaVersion` 固定为 2**。

### 4.6 死信与重放

- 死信表 `bus_dead_letter` 以 `(domain, event_id)` 唯一，保留 `tenant_id`、`aggregate_id`、`aggregate_version`、`op`、`source`、`payload_json`、`schema_version`、`trace_id`、`shard`、尝试次数、失败原因与重放状态。
- `DeadLetterService.listPending(domain, limit)` 按进入死信时间升序返回待重放死信（limit 限制到 1~1000）。
- `DeadLetterService.replay(deadLetterId)`：
  - 死信不存在或 `replay_status != 0` 返回 `false`（幂等）；
  - 若原 outbox 行仍存在（按 `event_id` 匹配，不论是否逻辑删除），原地复位为 `PENDING(0)`、`attempts=0`、`next_attempt_at=NOW(3)`、清空租约/错误、重新 `is_deleted=0`，并按当前 `shardCount` 重算分片；
  - 若原行已被物理清理，则按死信快照重建 outbox 行，`event_id` 保持不变；`event_id` 非数字且未提供 `SnowflakeIdGenerator` 时抛 `BusinessException`；
  - 最后标记 `replay_status=1` 与 `replayed_time`。
- 重放后的行重新进入正常 relay 流程，仍可能再次失败进入死信。

### 4.7 outbox 状态机

```text
                 ┌──────────── promote / replay ────────────┐
                 ▼                                            │
  [0 PENDING] ──领取──▶ [4 INFLIGHT] ──成功──▶ [1 SENT]（逻辑删除 is_deleted=1）
      ▲                    │  ├─可重试(未超限)──▶ [5 RETRY] ──到期后 tier1 再领取──▶ [4 INFLIGHT]
      │                    │  └─不可重试或超限──▶ [3 DEAD] + bus_dead_letter（is_deleted=1）
      └── 租约过期回收 ─────┘
```

状态码：`0=PENDING`、`1=SENT`、`2=MERGED`（保留兼容，不再写入）、`3=DEAD`、`4=INFLIGHT`、`5=RETRY`。

## 5. 全量回填

### 5.1 批次模型

- **手动批次**：接入方调用 `DomainRegistry.republishService(domain).createManual(tenantId, request)`，立即建 `WAITING` 批次并同步调用 `DataDomain.count(tenantId, scopeIds)` 估算 `totalCount`（仅用于进度展示）。`nightOnly` 默认 `true`，为 `false` 时可在窗口外执行。
- **定期批次**：`bus.republish.enabled=true` 时，调度器按 `bus.republish.cron` 触发 `BackfillExecutor.createScheduledBatch`。已有未完成定期批次（`WAITING/RUNNING/PAUSED`）或最近一个 `DONE` 定期批次完成时间距今不足 `interval-days` 天时不建批。
- 批次状态：`0=WAITING`、`1=RUNNING`、`2=PAUSED`、`3=DONE`、`4=FAILED`；进入终态写入 `finished_time`。

### 5.2 执行循环

`DomainScheduler` 每秒触发每个域的 `BackfillExecutor.tick`，单次执行受 `run-budget-ms`（默认 60 秒）预算约束：

1. 尝试获取 Redisson 锁 `bus:republish:{domain}`；获取失败直接返回（多实例互斥）。
2. 根据 `bus.republish.zone` 判断当前是否处于夜间窗口（`window-start` 晚于 `window-end` 表示跨天）。窗口外把 `night_only=1` 的 `RUNNING` 批次置为 `PAUSED`。
3. 按优先级挑选批次：`MANUAL` 先于 `SCHEDULED`，同类按批次主键升序；窗口外只挑 `night_only=0` 的批次。每次挑选会把选中批次状态置为 `RUNNING`。
4. 背压：若该域 `source=REPUBLISH` 且未完成（`PENDING/RETRY`）的 outbox 行数超过 `backpressure`（默认 5000），本轮直接返回，等待 relay 消化。
5. 每页大小 `chunk = max(1, min(pageSize, ratePerSecond))`，交给 `BackfillPageWriter.writePage`：
   - 同一事务内按「租户 → 范围 → 主键」游标读取当前页主键；
   - `PageResult.written` 为本页实际写入 outbox 的行数；
   - 按速率限速：写完一页后若耗时小于 `written * 1000 / ratePerSecond`，补齐睡眠。
6. 若页面写入抛异常，累加批次 `fail_count` 并记录 `last_error`；达到 `max-fail-count` 置 `FAILED`，否则下次 tick 从游标继续。

### 5.3 游标与快照写入

`BackfillPageWriter.doWritePage` 的游标推进逻辑：

- 手动批次起点固定为 `batch.tenantId`，只处理该租户；定期批次通过 `DataDomain.nextTenant(null)` 从最小租户开始。
- 租户内先 `nextScope(tenantId, afterScopeId, scopeIds)` 找范围，再 `pageIds(tenantId, scopeId, afterId, limit)` 取主键页。
- 写入快照前，按 `watermark_start`（建批时间）查询 `RealtimeOverrideTracker`，跳过本进程在窗口内已成功提交实时变更的聚合（仅本进程减载，不承担跨实例正确性）。
- 同一事务内 `OutboxWriter.lockVersions` 锁版本、读当前快照（PAYLOAD）或只登记主键（ID），写入 `op=SNAPSHOT`、`source=REPUBLISH` 的 outbox 行；然后 `RepublishMapper.advance` 把游标推进到本页最后主键并累加 `written_count`。
- 空页/空范围/空租户的遍历在单事务内最多循环 1000 步（`MAX_EMPTY_STEPS`），避免无界循环；手动批次空转时置 `PAUSED`，定期批次跳到下一租户。
- 所有租户与范围遍历完成后置 `DONE`。
- **回填事件与实时事件共用同一 outbox 与 relay**：每次回填生成新的 `event_id`，版本继续递增；跨实例的最终一致性由版本锁（生产端）与消费端版本条件写入兜底。

### 5.4 实时覆盖如何工作

`RealtimeOverrideTracker` 是进程内的按域记录结构，`OutboxWriter.writeRows` 在 `source=CHANGE` 写入时注册 `afterCommit` 回调，仅当事务成功提交后标记 `(domain, aggregateId, 时间)`。`BackfillPageWriter` 写入某页前，跳过 `watermark_start` 之后被本进程实时变更覆盖的聚合。该优化只减少重复回填写入；**它不保证跨进程覆盖**，关闭窗口或其它实例的实时变更依靠版本行锁和消费端 `aggregate_version` 条件写保证收敛。

## 6. 清理

`OutboxCleaner` 在每个域的清理 cron（时区取 `bus.republish.zone`）执行，使用 Redisson 锁 `bus:cleanup:{domain}`：

- 过期 outbox：`domain=?`、`is_deleted=0`、`status IN (SENT, DEAD)` 且 `created_time < NOW - retain-days`，每批 `batch-size`（默认 5000），最多 100 轮；
- 已处理死信：`replay_status != 0`（已重放）且超过 `dead-retain-days` 置逻辑删除；
- `DONE` 批次：`finished_time` 早于 `batch-retain-days` 置逻辑删除；
- 清理只把 `is_deleted` 置 1，不物理删除。

## 7. 消费端机制

### 7.1 装配与配置校验

`DataSyncConsumerAutoConfiguration` 引入依赖即生效（`afterName = DataSourceAutoConfiguration`），但只有 `data-sync.consumer.domains.{domain}.enabled=true` 的域才创建消费者。`DataSyncConsumersFactory` 在启动阶段完成：

1. 索引全部 `MirrorDefinition`、`SnapshotLoader`、`ChangeHandler` Bean，重复注册同一域直接启动失败；
2. 解析公共配置与域级覆盖，调用 `ConsumerFactory.validate` 校验必填项、范围、Kafka 保留属性与重试预算；
3. 决定写入器：
   - `writer=jdbc`（默认）：需要 `MirrorDefinition` 且需要数据源；若配置了 `schema-update=true`，必须提供 `ddl` 并执行 `MirrorSchemaInitializer.update`；
   - 只注册 `ChangeHandler` 且没有 `MirrorDefinition`，或显式 `writer=custom`：走自定义处理，不写镜像表、不做 schema-update、不要求数据源；显式 `custom` 但缺少 `ChangeHandler` 启动失败；
   - `writer=jdbc` 且同时注册该域 `ChangeHandler`：写入器变成「先 `JdbcChangeWriter` 再 `ChangeHandler.handle`」。
4. 每个域按 `concurrency` 创建 1~64 个 `ConsumerWorker`，每个 worker 使用独立 `SyncStatus`，域级对外状态由 `AggregateSyncStatus` 聚合：全部追平才算追平、任一暂停即暂停、lag 求和（任一未知返回 -1）、失败次数取最大、最近错误优先取暂停者的。

### 7.2 Kafka 配置固定项

`ConsumerFactory.factory` 为每个 worker 新建 `KafkaConsumer`（消费者非线程安全，重建消费者时重新创建）：

- 固定写入：`enable.auto.commit=false`、`auto.offset.reset=earliest`（通知订阅可为 `latest`）、`max.poll.records=batch-size`、String key/value 反序列化器；
- 不允许通过 `kafka-properties` 覆盖：`bootstrap.servers`、`group.id`、`enable.auto.commit`、`auto.offset.reset`、`max.poll.records`、`key.deserializer`、`value.deserializer`；
- `concurrency > 1` 时禁止配置固定 `group.instance.id`（同组静态成员会互相 fence）；
- `rebuild=true` 强制 `concurrency=1`；
- 校验最坏退避等待之和 `< max.poll.interval.ms`（默认 300 秒）；等待退避期间不会 `poll`，超限会导致消费者被踢出消费组，因此启动时直接拒绝。

### 7.3 ConsumerWorker 消费循环

```text
loop:
  创建 Consumer → subscribe(topic, rebalanceListener)
  while running:
    处理人工恢复请求（resumeIfRequested）
    if (!initialized): initCatchUp
        - partitionsFor(topic)：topic 尚不存在则打印“等待创建”，sleep 后重试，不算失败
        - 读取 committed / endOffsets / beginningOffsets
        - rebuild=true：把 beginningOffsets 提交为消费组位点并 seekToBeginning
        - 需要追平（rebuild，或任一分区无已提交位点，或旧位点大于末尾）：记录 target=endOffsets，状态保持未追平
        - 否则：直接 markCaughtUp（正常重启且已有位点）
    records = poll(pollTimeout)
    if !records.isEmpty(): handle(records)
        - 解析每条消息为 Change，并记录每分区首 offset 与“末 offset+1”待提交位点
        - 校验 + 写入器 upsertBatch（可能包含 ID 回查、同批折叠、版本条件 SQL）
        - 失败：consecutiveFailures+1、failedAttempts+1
            - 未耗尽：rewind 到首 offset，指数退避 sleep，返回 false（不提交位点）
            - 耗尽：rewind，pause 全部分配分区，标记 suspended，保留位点，返回 false
        - 成功：逐条回调 onReceived、调用 onBatch；记录 processed（内存中已成功位点）
               commitSync(commit)；提交失败只告警
               status.onSuccess() 清零连续失败；failedAttempts=0；记录指标
    periodic()（每秒最多一次）
        - 刷新 lag（本实例分配分区 currentLag 之和，未知 -1）
        - 若在追平中：检查各分区已提交位点是否达到 target 或 target 不大于 earliest → markCaughtUp
  异常退出循环：非主动停止时记录告警、按退避 sleep 后重建消费者
```

### 7.4 位点提交与重平衡

- 位点提交策略是「**先写库，后同步提交位点**」；提交失败不阻断消费，消息重投由版本条件跳过。
- `processed` 记录最近一次成功写库的每分区位点（`offset+1`）。`onPartitionsRevoked` 时把其中属于被收回分区的位点 `commitSync` 一次，减少重复消费；`onPartitionsLost` 直接清理记录。
- `onPartitionsAssigned` 时若当前处于暂停状态，立即 `pause` 新分配的分区，避免越过失败位点。
- 写入失败时 `rewind` 到本批每分区首条 offset 并 `seek`，不提交位点，保证不跳过消息。
- 耗尽后的暂停状态下 worker 仍在 `poll`（保持消费组成员身份）但不接收业务记录、不提交位点，直到人工调用恢复入口。通知消费者也一样。
- worker 停止时先 `wakeup()` 让消费者尽快退出并离组，等待线程退出（10 秒），超时才中断，避免直接中断导致分区等会话超时才重新分配。

### 7.5 幂等写入与同批折叠

- `BatchLatest.collapse` 先按主键收拢同一批内的变更：保留 `aggregate_version` 最大的一条；若最大条为 `DELETE`，再取同批中该主键版本更大（或相等）的最后一条非删除快照，以便先落下业务列再置删除标记；如果非删除快照版本小于最新删除事件，则不再写入旧快照。
- `JdbcChangeWriter` 的 UPSERT SQL 使用 `ON DUPLICATE KEY UPDATE`：
  - 每个业务列、`is_deleted`、`occurred_at` 都使用 `CASE WHEN VALUES(aggregate_version) >= COALESCE(aggregate_version, 0) THEN ... ELSE 旧值 END`；
  - `synced_time` 与 `aggregate_version` 同样条件更新，且 `aggregate_version` 必须**最后更新**（MySQL 赋值从左到右求值，后面列会读到前面已更新的值）；
  - 删除语句只更新 `is_deleted=1`、`occurred_at`、`synced_time`（同版本条件），不物理删除、不清空业务列。
- 版本相等也允许更新：表示同一事件的重放，或 v1 无版本号消息（`aggregateVersion=0`）。
- 每个域使用独立的 `TransactionTemplate`（基于对应数据源的 `DataSourceTransactionManager`），整批 UPSERT 与 DELETE 在同一本地事务中执行；单条写入失败整批回滚并进入重试。

### 7.6 追平判断

`CatchUpTracker` 是包内工具，按**消费组在 topic 全部分区上的已提交位点**判断：

- 需要追平 `needed`：`rebuild=true`，或任一分区没有已提交位点；
- `aheadOfEnd`：topic 被删除重建后旧位点可能大于当前末尾，此时也进入追平；
- `reached`：每个分区已提交位点 ≥ 启动时记录的 `target`，或该分区 `target ≤ 最早位点`（空分区）。

行为要点：首次接入从「未追平」开始，追平后 `caughtUp=true` 且之后不会回退；正常重启已有位点直接视为已追平；`rebuild=true` 会把位点重置到最早并从头消费，追平后需改回 `false`。该设计是本仓库业务特定语义，并非业界通用标准。

### 7.7 自定义处理与先同步再通知

- `ChangeHandler.of(domain, change -> ...)` 或 `ChangeHandler.batch(...)` 注册 Bean；快照类型取 `handler.domain()`。
- `custom` 路径直接以 `ChangeHandler.handle(changes)` 作为 `ChangeWriter`，不创建 JDBC 写入器和事务模板（处理逻辑自行决定事务边界）。
- `jdbc + ChangeHandler` 路径先执行 JDBC 幂等写入，成功后调用处理器；处理器抛异常会触发整批重试，镜像写入由版本条件幂等，但处理器/外部通知可能重复执行。
- 该路径只保证「至少一次送达处理器」，没有本地收件箱；需要框架防重与发送调度时使用可靠通知模块。

## 8. 可靠通知机制

### 8.1 两条独立链路

```text
Kafka 事件（topic bus.v1.{domain}，独立消费组）
   │
   ▼
ConsumerWorker（复用消费内核：拉取、解析、位点、退避暂停）
   │ upsertBatch：逐条事件单独事务
   ▼
NotificationEventProcessor
   │  1. INSERT bus_notification_inbox(subscriber, domain, event_id)
   │       └─ 唯一键冲突 → 已处理过，直接跳过（不调用处理器）
   │  2. 默认跳过 source=REPUBLISH / op=SNAPSHOT 的回填事件（登记为已跳过）
   │  3. 调用 NotificationHandler.handle(change, actions)
   │       ├─ 业务可写自己的站内通知表等（加入同一本地事务）
   │       └─ actions.enqueue(action) → 收集待写入动作，返回 intentId
   │  4. 同事务批量 INSERT bus_notification_intent（若不登记动作则只占收件箱）
   │  5. 提交成功 → 消费端再 commitSync Kafka 位点
   │     事务失败 → 收件箱、业务写入、意图全部回滚，事件留在原分区重试
   ▼
NotificationIntentDispatcher（独立线程池，默认 1 线程，可配）
   │  1. 回收过期 SENDING 租约（recoverExpired）
   │  2. 领取一条到期意图（SKIP LOCKED；同一排序键只允许最老非终态动作被领取）
   │  3. 调用 NotificationSender.send(task)，按 DeliveryResult 分类推进状态
   ▼
bus_notification_intent 状态机 + 人工处置（NotificationService）
```

### 8.2 收件箱语义

- 唯一键 `(subscriber, domain, event_id)`：`subscriber` 是稳定订阅名（`NotificationSubscription.name`），`domain` 是数据域，`event_id` 是信封事件身份。
- `claim` 在业务事务内 `INSERT`，唯一键冲突返回 false 跳过处理器。MySQL 唯一键冲突只影响该语句、不会让事务进入只能回滚状态。
- 处理器抛异常 → 事务回滚 → 收件箱记录也不存在 → 事件后续重试会再次进入处理器（这是允许的）；一旦事务提交成功，后续重复投递/位点提交失败/重启都会被收件箱挡住。
- 收件箱不自动过期；删除收件箱记录或把 Kafka 位点重置到保留范围外，会让同一事件再次进入处理器。保留期必须覆盖 Kafka 保留期、人工重置位点与灾备恢复范围。

### 8.3 通知意图状态机

| 状态 | 含义 | 迁移触发 |
|---|---|---|
| `PENDING` | 已登记，等待领取 | 事件事务提交时写入 |
| `SENDING` | 已被执行器领取并设置租约 | 领取成功 |
| `RETRY_WAIT` | 可重试或幂等渠道结果不明后延迟重试 | 调用返回 `retryable`，或 `unknown` 且渠道 `supportsIdempotentRetry=true`，且未达 `dispatch.max-attempts` |
| `SENT` | 渠道已受理 | 返回 `delivered(receipt)`；记录 `receipt` 与 `sent_time` |
| `FAILED` | 不再自动发送 | 返回 `permanent`，或 `retryable` 耗尽次数，或租约过期且非幂等渠道/预算耗尽等 |
| `UNKNOWN` | 无法确认渠道是否已受理 | 非幂等渠道返回 `unknown`、适配器抛异常/返回 null、租约过期且无法确认、幂等渠道耗尽次数；**不会自动重发** |
| `CANCELLED` | 人工取消，未发送 | `cancel(intentId)`；只允许 `PENDING/RETRY_WAIT/FAILED` |
| `RESOLVED` | 人工确认失败/不明结果已处理 | `resolve(intentId)`；只允许 `FAILED/UNKNOWN`，不发送消息 |

- 所有回写都以 `WHERE status='SENDING' AND claim_token=?` 做乐观校验，丢失租约的旧执行者无法覆盖数据库。
- **排序键（orderingKey）**：同一 `(subscriber, channel, ordering_key)` 下，只允许 ID 最小的非终态（非 `SENT/CANCELLED/RESOLVED`）动作被领取；前序失败或 `UNKNOWN` 会阻塞后续，直到人工 `resolve` 或 `cancel`。不同排序键互不阻塞。`orderingKey` 为空表示无序动作。
- 租约回收 `recoverExpired`：对 `SENDING` 且 `lease_until < NOW(3)` 的任务：
  - 幂等渠道且 `attempts < maxAttempts` → 重新入队 `RETRY_WAIT`；
  - 幂等渠道且次数耗尽 → `UNKNOWN`；
  - 非幂等渠道 → `UNKNOWN`（不能假定没发送）。
- `expireExhausted` 在每次执行器首次循环时运行一次，处理调低 `dispatch.max-attempts` 后遗留的 `RETRY_WAIT`：幂等渠道置 `UNKNOWN`，其余置 `FAILED`。

### 8.4 结果分类契约

| `DeliveryResult` | 含义 | 框架行为 |
|---|---|---|
| `delivered(receipt)` | 渠道明确受理（不等于用户已读） | `SENT` |
| `retryable(reason)` | 确定本次未受理，可重试 | 未耗尽 → `RETRY_WAIT`（指数退避）；耗尽 → `FAILED` |
| `permanent(reason)` | 参数/权限/业务校验等确定性失败 | 直接 `FAILED` |
| `unknown(reason)` | 超时、响应丢失等无法判断是否受理 | 渠道 `supportsIdempotentRetry=true` 且未耗尽 → `RETRY_WAIT`；否则 `UNKNOWN` |

- 适配器抛异常或返回 `null` 一律按 `unknown` 处理。
- 只有 `supportsIdempotentRetry()==true` 时框架才会在结果不明后自动重发；`NotificationTask.intentId()` 是稳定幂等键，适配器应映射为渠道幂等键。

## 9. 一致性与语义总结

| 维度 | 保证 |
|---|---|
| 业务写入与事件登记 | 同一本地事务原子提交/回滚（要求业务行与总线表在同一数据源） |
| Kafka 投递 | at-least-once；同聚合按 `aggregate_version` 严格递增（同聚合队头 + Kafka key 分区内有序） |
| 消费端镜像 | effectively-once：版本条件 UPSERT 丢弃旧版本，重复投递安全；位点提交失败自动重投 |
| 端到端顺序 | 不承诺跨聚合全局顺序；同聚合有序，但生产端并发事务的提交顺序以版本行锁的串行化结果为准 |
| 消费失败 | 有界重试、耗尽暂停分区并保留位点；无消费端死信表，恢复靠人工 `resume` 或生产端全量重发 |
| 可靠通知入站 | 已提交事件不会再次进入处理器（事务收件箱）；失败事务回滚后可重入 |
| 可靠通知出站 | 至少一次尝试；结果不明永不盲目重发（除非渠道声明幂等重试）；排序键内串行，不保证全局顺序 |
| 全量回填 | 与实时共用 outbox 与版本流；`event_id` 每次新生成；数据正确性依赖版本条件收敛 |
| 清理 | 只逻辑删除，不物理删除 |

### 设计取舍与已知边界

- **D-08**：追平判断（`caughtUp` / `rebuild`）为本仓库业务特定设计，非业界标准。
- **D-12**：SDK 不定义 HTTP 路径；重发、死信、通知意图处置接口由业务服务按自身鉴权与租户归属规则暴露。
- **无自定义传输 SPI**：替换 Kafka 只能通过自定义 `Producer<String, String>` Bean，不能替换领取/重试/状态推进逻辑。
- **消费端无死信表**：数据同步失败暂停并保留 Kafka 位点，需要补数据时由生产端发起全量重发。
- **全量回填进入同一状态流**：通知场景默认在可靠通知模块内跳过回填事件；普通 `ChangeHandler` 需自行过滤 `source=REPUBLISH` / `op=SNAPSHOT`。
