# Relay 投递机制

Relay 是 `data-sync-bus` 生产端最核心的机制。它不是「后台线程扫表发 Kafka」这么简单：多个实例要协作分担分片，发送耗时可能跨越租约，发送成功与数据库回写之间天然存在故障窗口。本页从 Outbox 的双写问题出发，逐层解释 Relay 的每个组件为什么存在、如何协作、失败后怎样恢复。

::: tip 核心要点
- **分片保序**：`shard = floorMod(aggregateId, shardCount)`，同一聚合必落同一分片；领取 SQL 再按 `aggregate_version` 顺序出队。
- **三层保护**：Redisson 分片锁（实例互斥）→ 数据库行租约（限时处理权）→ `claim_token` 围栏（失去租约的旧持有者无法回写状态）。
- **发送期间续租**：等待 Kafka Future 期间持续续租，慢发送不会丢处理权。
- **失败路径明确**：可重试错误按指数退避；不可重试错误与重试超限进 `bus_dead_letter`，保留原 `event_id` 支持人工重放。
- **唤醒 + 兜底**：`afterCommit` 即时唤醒，`scan-interval-ms` 周期扫描兜底；唤醒丢失只影响时延。
:::

## 1. 什么是 Relay

要理解 Relay，先看 Outbox。业务服务需要同时完成两件事：

1. 更新自己的业务数据库；
2. 让 Kafka 下游知道这次变更。

这涉及两个相互独立的资源：关系型数据库与 Kafka。为了让业务提交与消息发布之间的状态可恢复，Outbox 模式把「登记待发送事件」放进业务数据库事务，形成 `bus_outbox` 表；**Relay 则是在业务事务之外，专门负责把 Outbox 中已提交的事件可靠投递到 Kafka 的后台机制**。

```text
业务请求
   │
   ▼
业务数据库事务
   ├── 业务表写入
   ├── bus_aggregate_version 递增
   └── bus_outbox 事件登记（status = PENDING）
   │
   ▼
数据库事务提交
   │
   ├── afterCommit：本进程 WakeupSignal + Redis 广播唤醒
   ▼
Relay 后台投递
   ├── 分片锁竞争 → 条件更新领取 INFLIGHT（claim_token + lease_until）
   ├── 等待期间续租 → Kafka Producer 批量发送
   └── 按 token 回写 SENT / RETRY / DEAD；失租则不回写
   │
   ▼
Kafka（bus.v1.{domain}，key = aggregateId）
   │
   ▼
下游消费者（幂等写镜像 / Inbox 去重）
```

各组件职责边界：

| 组件 | 负责什么 | 不负责什么 |
|---|---|---|
| Outbox | 事务内持久化「要发什么」 | 不接触 Kafka |
| Relay | 领取、租约维护、调用 Kafka、回写状态 | 不决定业务事务何时提交 |
| `MessageDispatcher` | 信封序列化、Kafka 发送与结果分类 | 不直接更新数据库状态 |
| 消费端 | 幂等处理重复与乱序消息 | 不保证 Kafka 只送一次 |

Relay 与普通定时任务的区别在于：**正常情况下由 `afterCommit` 信号即时唤醒，定时扫描只是兜底**；并且投递权被「分片锁 + 行租约 + 令牌围栏」三层保护，而不是简单轮询全表。

## 2. 为什么不在业务事务中直接发送 Kafka

### 场景 A：业务事务回滚，但消息已发送

```text
Kafka 发送成功 ──▶ 业务 SQL 失败 ──▶ 事务回滚 ──▶ Kafka 中已经存在一条无效消息
```

下游会看到一笔从未在源库生效的变更。即使补偿发送一条反向事件，也无法消除已经产生的外部通知副作用。

### 场景 B：业务事务提交成功，但消息发送失败

```text
业务数据库提交成功 ──▶ Kafka 发送失败 ──▶ 数据库已有新数据，Kafka 没有对应事件
```

此时业务进程若崩溃或不做补偿，下游将永久缺失这次变更。

### 替代方案对比

下表是常见技术方案的分析，不代表本项目曾做过这些历史选型：

| 方案 | 事务一致性 | 主要代价 |
|---|---|---|
| 业务事务内直接发 Kafka | 无法解决 A/B 两类失败 | 需要补偿机制，且无法在回滚时撤回已发消息 |
| 提交后异步发送（内存队列 / `@Async`） | 进程崩溃即丢事件 | 无持久化，重启后无法恢复 |
| **Transactional Outbox + Relay**（本项目） | 业务库与 Outbox 原子提交；Relay 至少一次投递 | 重复投递不可避免，消费端必须幂等；增加扫描与回写开销 |
| CDC / Binlog 订阅 | 不承担业务写表耦合，可捕获所有行变更 | 需 Debezium 等组件与 binlog 权限；无法表达「业务事件」与自定义 `aggregate_version`；回填与实时变更顺序更难协调 |

Outbox + Relay 能消除双写导致的数据丢失与幽灵消息，但**不能宣称端到端 exactly-once**：`Kafka 发送成功` 与 `数据库标记 SENT` 之间仍然可能无法原子完成。

## 3. 为什么需要分片

### 分片如何计算

写入 Outbox 时，`OutboxWriter.writeRows()` 计算：

```java
int shard = Math.floorMod(aggregateId, shardCount);
```

`bus.publisher.shard-count` 默认 `8`，必须大于 0。`DomainComponentsFactory` 为每个域生成 `0 .. shardCount-1` 的分片列表，每个分片对应一个锁 Key `bus:relay:{domain}:{shard}`。

相同 `aggregateId` 的所有事件必然落在同一个分片中。这一点至关重要：Relay 的领取 SQL 还要保证同聚合按 `aggregate_version` 顺序出队，如果同一聚合的事件分散在不同分片，两个线程可能并发发送同一聚合的旧版本与新版本，导致 Kafka 分区内顺序与数据库提交顺序不一致。

### 线程与实例协作

`RelayWorker.start()` 为当前实例创建固定大小为 `shardCount` 的守护线程池（线程名均为 `bus-relay-{domain}`），每个分片提交一个 `loop(shard)` 任务。每个分片线程循环抢锁：

- 抢到锁：反复调用 `runOnce(shard)` 直到本轮无更多可领事件；
- 未抢到锁：调用 `wakeup.await(scanIntervalMs)` 等待唤醒或下个扫描周期（默认 1000ms）。

于是一个 8 分片、3 实例的生产端集群，最多可有 8 个实例同时各持有一部分分片，其余实例处于等待状态；某实例宕机后，其分片锁失效，由其它实例接手。**不需要选主，也不存在单点。**

### 为什么不用全局单线程

全局单线程处理方式会让所有聚合的投递串行化，吞吐量受限于单分区 Kafka 发送时延，且一个慢聚合会拖慢所有业务。分片将并行度提高到 `shardCount`（受数据库与 Kafka 承载能力约束），同时保留了同聚合有序。

### 为什么运行期间不能随意改变分片数

分片值是写入 Outbox 时固化的列。若扩容或缩容 `shard-count`，存量的 `PENDING` / `INFLIGHT` / `RETRY` 行仍带有旧 `shard`，新实例按新模数只扫描新分片，这些行将永远不被领取。

因此 `DomainComponents.start()` 在启动前执行 `outboxStore.countMismatchedShard(domain, shardCount)`：只要存在未完成行（`status IN (0,4,5) AND is_deleted=0`）的 `shard` 与 `floorMod(aggregate_id, shardCount)` 不符，就直接拒绝启动。变更分片数的正确窗口是确认该域没有在途 Outbox 行之后。

![Relay 分片锁与唤醒协作](../public/diagrams/relay-sharding-lock.svg)

## 4. 为什么需要 Redisson 分布式锁

当同一生产端域部署多个实例时，若没有互斥，两个实例可能同时领取同一个分片的同一批 Outbox 行。即使数据库的条件更新能防止双方都把 `status` 从 `PENDING` 改成 `INFLIGHT`，双方仍会重复执行快照回查与 Kafka 发送，产生无意义的并发压力。

Relay 用 Redisson 分布式锁控制**分片处理权**：

- 锁 Key：`bus:relay:{domain}:{shard}`（`SyncProperties.shardLock`）；
- 调用方式：`lock.tryLock(0, -1L, TimeUnit.MILLISECONDS)`，即 `waitTime = 0` 非阻塞抢锁，`leaseTime = -1` 启用 **Redisson Watchdog 自动续期**；
- 抢锁失败：不计错误，直接 `idleWait()`，等待 `WakeupSignal` 或 `scanIntervalMs` 超时后重试；
- 释放：在 `finally` 中判断 `lock.isHeldByCurrentThread()` 后 `unlock()`；
- 持有者进程宕机：Watchdog 停止续期，Redis 键在锁租期到期后自动释放，其它实例即可获得该分片处理权。

自动创建 `RedissonClient` 时（`BusRedissonClients`），Starter 只支持**单机 Redis**（检测到 cluster/sentinel 配置会拒绝启动并要求自行提供 `RedissonClient` Bean），并在启动时用 `bus:startup` 键探测连通性。这限制了 Redis 拓扑，但保证分片锁语义简单可预期。

::: warning 分布式锁不等于行租约
Redisson 分片锁解决「哪个实例可以处理某个分片」，由 Redis 与看门狗维护；行租约解决「哪个持有者可以继续处理并回写已领取的具体 Outbox 行」，由数据库 `lease_until` 与 `claim_token` 维护。两者作用层次与故障恢复机制完全不同，不能混为一谈。
:::

## 5. 为什么还需要数据库行租约

Redisson 锁保护的是分片线程，但发送 Kafka 可能耗时很长；更重要的是，如果进程在发送途中失去分片锁（例如 Redis 连接抖动导致 Watchdog 无法续期），另一个实例可能重新处理同一分片。此时旧持有者若仍能把数据库状态回写为 `SENT`，就会把新持有者持有中的记录覆盖成错误状态。

因此 Relay 在数据库层再建立一道**行级处理权**：

| 字段 / 机制 | 作用 |
|---|---|
| `status = INFLIGHT(4)` | 标记该行已被领取，普通领取查询不再选中它 |
| `claim_token` | 领取时生成的 32 位 UUID，同一批次所有行共享；所有后续更新都必须带 `status = 4 AND claim_token = #{token}` |
| `lease_until` | 数据库 `NOW(3)` 计算的行租约到期时间；过期后其它实例可回收 |
| `LeaseHold` | 进程内以 `System.nanoTime()` 单调时钟判断是否需要续租，避免受系统时钟回拨影响 |

文字化的权限关系：

```text
Redisson 分片锁 ── 控制谁可以处理某个分片
        │
        ▼
数据库行租约（INFLIGHT + lease_until）── 控制已领取行的处理权与回收
        │
        ▼
claim_token ── 防止失去租约的旧持有者继续覆盖新持有者的状态
```

`RelayStateService` 的 `markSent` / `markRetryBatch` / `markDead` 全部以 `status = 4 AND claim_token = #{token}` 为 WHERE 条件，并且要求影响行数等于传入 ID 数，否则抛 `IllegalStateException` 使状态回写事务回滚。这意味着：**即使状态被其它实例回收并重新领取，旧持有者也绝不可能把新持有者的行改掉。**

## 6. 为什么需要续租

### 租约时长与 Kafka 超时的关系

`bus.publisher.lease-ms` 默认 `45000` ms。启动校验 `validatePublisher(deliveryTimeoutMs)` 强制要求：

```text
leaseMs >= delivery.timeout.ms + 5000
```

Kafka  Producer 默认 `delivery.timeout.ms = 30000` ms，因此租约至少 35000 ms。这个关系的意义是：一次 `producer.send(...).get()` 最坏等待 `delivery.timeout.ms`，加上批量发送与状态回写时间后，租约才可能到期；若租约比 Kafka 超时还短，正常发送还没结束，行租约就已过期并被回收。

另外还强制满足：

```text
0 < renew-interval-ms < leaseMs / 2
renew-interval-ms < renew-stale-ms < leaseMs
```

默认值分别为 `renew-interval-ms = 500`、`renew-stale-ms = 2000`。

### 续租在何处发生

`MessageDispatcher` 在每个 `producer.send()` 之前、`producer.flush()` 之前、以及每次 200ms 轮询 `future.get()` 之前都会调用 `onWait.run()`，即 `LeaseHold.renewIfDue()`。`RelayWorker.runOnce()` 在领取后也先调用一次 `renewIfDue()`。

`LeaseHold` 内部维护两个单调时钟时间戳：

- `lastRenewNanos`：最近一次**成功续租**的时间；
- `lastAttemptNanos`：最近一次**发起续租**的时间。

续租 SQL 为：

```sql
UPDATE bus_outbox
SET lease_until = DATE_ADD(NOW(3), INTERVAL #{leaseMs} * 1000 MICROSECOND)
WHERE status = 4 AND claim_token = #{token} AND id IN (...)
```

这里体现了两类时钟的分工：数据库 `NOW(3)` 是所有实例共享的租约裁判，避免不同机器时钟漂移导致不一致；`System.nanoTime()` 是本机单调时钟，用来判断「多久没成功续租」，不受 NTP 校时或系统时钟回拨干扰。

### 续租失败意味着什么

- 若 `now - lastRenewNanos > renewStaleMs`：判定已经失租，`held` 置为 `false`；
- 若 `renewLease` 更新行数不等于批次大小（例如已被 `sweepExpiredLeases` 回收、被其它实例重新领取）：同样判定失租；
- 发送结束后调用 `hold.stillHeld()` 再次检查并尝试续租；一旦失租，**本轮完全不执行 `markSent` / `markRetry` / `markDead`**，记录「发送结束时已失去租约，本轮不回写」告警。

失租后，已发送成功的 Kafka 消息仍留在 Kafka 中，等租约过期回收并由其他实例重新领取后再次投递——这正是至少一次投递的来源之一。

![Relay 领取、续租与状态回写流程](../public/diagrams/relay-claim-lease-flow.svg)

## 7. Relay 如何领取 Outbox 消息

入口是 `RelayStateService.claim(domain, shard, batchSize, leaseMs)`，在一个事务内（遇死锁或领取竞争最多重试 3 次）执行「一次筛选 + 条件更新抢占」。

### 候选筛选与聚合队头限制

`OutboxMapper.xml` 的 `selectClaimable` 核心逻辑：

```sql
SELECT o.*
FROM bus_outbox o
LEFT JOIN bus_outbox earlier
  ON earlier.domain = o.domain
 AND earlier.aggregate_id = o.aggregate_id
 AND earlier.aggregate_version < o.aggregate_version
 AND earlier.is_deleted = 0
 AND earlier.status IN (0, 4, 5)
WHERE o.domain = #{domain}
  AND o.shard = #{shard}
  AND o.is_deleted = 0
  AND o.next_attempt_at <= NOW(3)
  AND earlier.id IS NULL
  AND (o.status = 5
       OR (o.status = 0 AND (o.attempts > 0
                             OR o.source IN ('CHANGE', 'REPUBLISH'))))
ORDER BY
  CASE
    WHEN o.status = 5 OR (o.status = 0 AND o.attempts > 0) THEN 1
    WHEN o.source = 'CHANGE' THEN 2
    ELSE 3
  END,
  o.aggregate_id, o.aggregate_version, o.id
LIMIT #{limit}
```

用通俗语言拆解：

1. **反连接 `LEFT JOIN ... earlier.id IS NULL`**：排查是否存在同一数据域、同一 `aggregateId`、版本号更小、且尚未结束（`status IN (PENDING, INFLIGHT, RETRY)`、未逻辑删除）的前序事件。若存在，则当前行不是「队头」，本轮不允许领取。`SENT(1)` 和 `DEAD(3)` 均已逻辑删除，不会永久阻塞后续版本，因此毒消息进入死信后，同聚合后续变更可以继续投递。
2. **候选状态**：`RETRY(5)` 或 `PENDING(0)` 且（`attempts > 0` 或是 `CHANGE` / `REPUBLISH` 首次投递）；`INFLIGHT(4)` 永不入选，`next_attempt_at` 尚未到期的行也不入选。
3. **条件更新抢占**：筛出最多 `batchSize`（默认 500）行后生成 UUID `claim_token`，用 `markInflight` 条件更新为 `status = 4`，同时写入 `claim_token` 和基于数据库 `NOW(3)` 的 `lease_until`。若更新行数不符，抛 `CannotAcquireLockException` 并最多重试 3 次。

### 三级领取优先级

`ORDER BY CASE` 把候选行分为三档：

1. **最高优先级**：`RETRY` 或租约回收后 `attempts > 0` 的 `PENDING` 行——已经失败过或曾经中断，应尽快收敛；
2. **次优先级**：首次投递的 `source = 'CHANGE'` 实时业务变更——降低实时同步延迟；
3. **最低优先级**：首次投递的 `source = 'REPUBLISH'` 回填快照——让位于实时流量，避免夜间回填挤占实时投递资源。

同级按 `aggregate_id, aggregate_version, id` 升序，保证同聚合的确定顺序。这种优先级安排兼顾了失败收敛、实时事件时延与回填公平性，但也意味着**大量重试积压时，实时事件与回填都会等待重试先被处理**。

## 8. Relay 如何发送消息

领取成功后，`RelayWorker.runOnce()` 顺序执行：

1. `IdSnapshotHydrator.fill(rows)`：若该域是 `ID` 模式，对非 DELETE 事件按 `aggregateId` 去重后调用 `DataDomain.loadSnapshot`（每批 500）回查最新快照并写回 `payloadJson`；`Operation.DELETE` 不回查，直接发送 `{}`。回查异常或快照为 null 归入 `retryable`。
2. `MessageDispatcher.send(ready, hold::renewIfDue)`：
   - `EnvelopeFactory.assemble(row)` 组装 v2 信封：`schemaVersion` **固定为 2**（`3` 仅存在于 Outbox / 死信行标记待回查）、`payload` 来自 `payloadJson`、`occurredAt` 按 `bus.republish.zone` 转换、`producer` 缺省回退到 `bus.producer`。
   - `EnvelopeCodec.write(envelope)` 序列化为 JSON；编码后 UTF-8 字节数超过该域 `maxMessageBytes`（默认 204800）直接归为 `fatal`，不调用 Kafka。
   - 逐条 `producer.send(new ProducerRecord<>(topic, String.valueOf(aggregateId), encodedValue))`，默认 topic `bus.v1.{domain}`（仅单域时 `bus.kafka.topic` 可覆盖）；**key 为 `aggregateId`**，保证同聚合进入同一 Kafka 分区。
   - 批量 `flush()` 后逐条等待 Future，总等待超时 60000ms，每 200ms 轮询一次；每个等待点都触发续租回调。
   - Starter 强制设置 `enable.idempotence=true`、`acks=all`、`max.in.flight.requests.per.connection=5`，这些项不可由 `bus.kafka.properties` 覆盖；`delivery.timeout.ms` 默认 30000ms 可覆盖，但需同步满足租约校验。

### 异常的真实分类

`MessageDispatcher.isFatal(Throwable)` **仅**把以下 6 类视为不可重试（fatal）：

| 不可重试异常 | 典型原因 |
|---|---|
| `RecordTooLargeException` | 单条记录超过 Kafka 配置上限 |
| `SerializationException` | 序列化失败 |
| `IllegalArgumentException` | 参数非法（如装配阶段超限） |
| `UnknownTopicOrPartitionException` | Topic 或分区不存在 |
| `InvalidTopicException` | Topic 名非法 |
| `TopicAuthorizationException` | 无权限写入 Topic |

其余异常全部归为**可重试**，包括 `org.apache.kafka.common.errors.TimeoutException`、`ExecutionException` 中的非 fatal cause、`InterruptedException`、60000ms 等待超时，以及同步 `send` / `flush` 抛出的其它 `RuntimeException`。不允许凭猜测扩展 fatal 列表。

## 9. Relay 如何处理发送结果

`OutboxStatus` 的真实状态值为 `PENDING(0)`、`SENT(1)`、`MERGED(2, 已废弃不写入)`、`DEAD(3)`、`INFLIGHT(4)`、`RETRY(5)`。

![Outbox 状态机](../public/diagrams/outbox-state-machine.svg)

| 迁移 | 条件 | SQL 关键动作 |
|---|---|---|
| `PENDING`/`RETRY` → `INFLIGHT` | 领取成功 | 写 `claim_token`、`lease_until = NOW(3) + leaseMs` |
| `INFLIGHT` → `SENT` | `markSent` | `status=1, is_deleted=1, sent_time=NOW(3)`，清 token/lease |
| `INFLIGHT` → `RETRY` | 可重试失败且未超预算 | `status=5, attempts+1, next_attempt_at=NOW(3)+退避`，清 token/lease |
| `INFLIGHT` → `DEAD` | fatal 或 `attempts > maxAttempts` | `status=3, is_deleted=1`，同事务写 `bus_dead_letter` 并保留原 `event_id` |
| `INFLIGHT` → `PENDING` | `sweepExpiredLeases` 每 5 秒扫描 | `lease_until < NOW(3)` 时清 token/lease；**不重置 `attempts`**；每轮 `LIMIT 500` 有界回收，积压时分轮收敛，避免大表单条 UPDATE 长时间持锁 |

退避由 `BackoffPolicy.delayMs(attempts)` 计算：`min(baseBackoffMs * 2^(attempts-1), maxBackoffMs)` 叠加 `jitterRatio` 抖动，默认基数 1000ms、上限 30000ms、抖动 0.2；`bus.publisher.max-attempts` 默认 10，只有可重试失败才递增 `attempts`，fatal 直接进死信不递增。

**注意区分逻辑删除与业务状态**：`is_deleted = 1` 是清理与可见性字段，`SENT(1)` 与 `DEAD(3)` 都会将其置 1；`status` 才是业务投递状态。`DeliveryMonitor.countDead` 按 `status = 3` 统计尚未重放的死信，不要求 `is_deleted = 0`，因此新死信会计入 `{prefix}.outbox.dead` Gauge，并在 `dead > 0` 时输出「总线告警」。排查时仍应同时查看 `bus_dead_letter` 表和日志中的「总线告警 ... 事件进入死信」。

死信重放通过 `DeadLetterService.replay(id)`（或 `restoreByEventId`）把对应 Outbox 行恢复为 `PENDING`、`attempts = 0`、`is_deleted = 0`，并标记死信 `replay_status = 1`；重放保留原 `event_id`，消费端仍按版本幂等处理。若重放后再次投递失败并进入死信，同一 `(domain, event_id)` 的死信行会复位为待重放，可再次重放。

## 10. 至少一次投递语义

考虑最常见的故障窗口：

```text
Relay 发送 Kafka 成功
        │
        ▼
Relay 回写数据库失败（进程崩溃 / 数据库不可用 / 失去租约）
        │
        ▼
Outbox 行仍是 INFLIGHT，租约到期后被 sweepExpiredLeases 回收为 PENDING
        │
        ▼
其它实例领取并再次投递 ──▶ Kafka 中出现同一 event_id 的两条消息
```

这不是缺陷，而是在「数据库与 Kafka 无法跨资源原子提交」前提下的必然结果。由此得出 MUST 级结论：**消费端必须实现幂等**。本项目的两层防线是：

- 镜像同步：`aggregate_version >= COALESCE(aggregate_version, 0)` 条件 UPSERT；
- 可靠通知：唯一键 `(subscriber, domain, event_id)` 的事务 Inbox。

概念区分：

- **At-least-once Delivery**：投递方保证消息至少到一次，可能重复；
- **Idempotent Consumer**：消费方对重复输入产生与一次输入相同的业务状态；
- **Effectively-once Processing**：两者结合后的业务结果语义；
- **Exactly-once Semantics**：跨数据库、Kafka 与外部渠道的恰好一次，本仓库不提供。

## 11. Relay 崩溃与恢复

![Relay 故障恢复流程](../public/diagrams/relay-recovery.svg)

把各类故障串成一条恢复链路：

1. **进程退出 / 线程异常退出**：分片线程消失，Redis 分片锁因 Watchdog 停止续期而过期（若 Redis 仍存活）；`RuntimeException` 在分片循环内被捕获只打日志，不中断其它分片。
2. **Redis 不可用**：分片锁无法获取或 Watchdog 失联；此时数据库行租约仍能保护已领取行的状态回写资格，但新分片不会被领取，Relay 暂停直至 Redis 恢复（或手动提供可用的 `RedissonClient`）。
3. **Kafka 超时或不可用**：非 fatal 失败进入 `RETRY` 并退避；若等待期间租约续租失败，本轮不回写，行租约最终过期回收。
4. **数据库暂时不可用**：`markSent` 等回写失败，事务回滚；Kafka 中可能已存在消息，等待数据库恢复后回收重投。
5. **定时扫描回收**：`DomainScheduler` 的 sweep 任务初始延迟 5 秒、每 5 秒执行 `RelayWorker.sweepExpired()`，把 `status = 4 AND lease_until < NOW(3)` 的行回收为 `PENDING`（`attempts` 不变），不放在分片线程内执行以避免死锁。
6. **其它实例接手**：其它存活实例获得分片锁，优先领取这些 `attempts > 0` 的回收行（优先级 1）；重复投递由消费端幂等挡住。

`RelayWorker.stop()` 会置 `running=false`、唤醒等待线程、`shutdown()` 线程池并最多等待 `bus.publisher.stop-wait-ms`（默认 35000ms），超时后 `shutdownNow()`。

## 12. 设计代价与边界

| 代价 / 边界 | 说明 |
|---|---|
| 分片数即并行上限 | 每域最多 `shardCount` 个分片线程并发；调大可提高吞吐但增加数据库与 Kafka 压力，且在途行存在时禁止修改 |
| Redis 可用性依赖 | 开启 `bus.enabled=true` 必须有 Redisson；自动创建仅支持单机 Redis |
| 数据库额外负载 | 每次领取含反连接查询 + 条件更新，发送期间定期 `renewLease`，结束后状态回写；批量大小与扫描间隔需按库容量校准 |
| 租约配置风险 | `lease-ms` 过小导致正常发送期间被回收；过大导致宕机后恢复变慢；`renew-stale-ms` 过小可能误判失租 |
| 同聚合队头阻塞 | 某版本长期 `RETRY` 会阻塞同聚合更高版本，但死信版本不阻塞；跨聚合互不影响 |
| 死信处置成本 | fatal 与重试超限需人工查因并调用 `DeadLetterService.replay` |
| 重复投递 | 至少一次语义下不可避免，下游必须幂等 |

## 13. 源码映射

Java 路径相对 `data-sync-producer-spring-boot-starter/src/main/java/com/datasync/starter/`；Mapper XML 相对该模块。

| 源码 | 职责 |
|---|---|
| `delivery/RelayWorker.java` | 分片线程池、Redisson `tryLock`、`runOnce` 主循环、失败分类与告警日志、`sweepExpired` |
| `delivery/RelayStateService.java` | `claim` 事务与死锁重试、`markInflight` / `markSent` / `markRetryBatch` / `markDead` / `renewLease` / `sweepExpiredLeases` 的条件更新封装 |
| `delivery/LeaseHold.java` | 基于 `System.nanoTime()` 的续租判定、失租标记与回写前检查 |
| `delivery/MessageDispatcher.java` | 信封序列化、Kafka `send`/`flush`、Future 等待与 `isFatal` 异常分类 |
| `delivery/EnvelopeFactory.java` | Outbox 行到 v2 `MessageEnvelope` 的装配 |
| `delivery/IdSnapshotHydrator.java` | ID 模式下领取后回查快照，DELETE 直接放行 |
| `delivery/BackoffPolicy.java`、`delivery/DeadLetterService.java` | 指数退避抖动、死信写入与人工重放 |
| `outbox/OutboxNotification.java`、`outbox/WakeupSignal.java` | `afterCommit` 本地唤醒与 Redis `RTopic` 跨实例广播、代际信号防丢失 |
| `config/SyncProperties.java`、`config/DomainComponents.java`、`config/DomainScheduler.java` | 默认值与启动校验、分片兼容性检查、sweep 与定时调度 |
| `mapper/OutboxMapper.xml`（`src/main/resources/com/datasync/starter/mapper/`） | `selectClaimable` 反连接与优先级、`markInflight`、续租、状态回写与回收 SQL |

接入配置与示例见[生产端 Starter](/guide/producer)；领取来源的写入侧见[Transactional Outbox 与 aggregate_version](/guide/outbox)；宕机后的消费端表现见[消费端幂等与恢复](/guide/consumer-internals)。
