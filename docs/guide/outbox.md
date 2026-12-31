# Transactional Outbox 与 aggregate_version

这篇专题解释变更是如何进入 `bus_outbox` 的，以及为什么每条变更必须携带单调递增的 `aggregate_version`。Relay 如何投递这些行见[Relay 投递机制](/guide/relay)。

::: tip 核心要点
- **原子性**：业务表、`bus_aggregate_version`、`bus_outbox` 共用业务事务，回滚一起回滚、提交一起生效。
- **锁顺序**：版本行先按主键升序加写锁（`version = version`），再统一 `version = version + 1` 递增，固定升序降低死锁概率。
- **同事务合并**：同一事务内对同一聚合的多次登记合并为一条 Outbox，最后一次操作决定 `op`。
- **两种快照模式**：`PAYLOAD` 事务内写完整快照；`ID` 只登记主键、提交后由 Relay 回查——投到 Kafka 的信封都是完整的。
- **唤醒只是加速**：`afterCommit` 唤醒丢失只影响投递时延，周期扫描兜底，不影响正确性。
:::

## 1. 什么是 Outbox

Outbox 是生产库中的一张事务性事件表 `bus_outbox`。业务服务更新业务表时，在同一个本地数据库事务中向 Outbox 插入一条或多条待发送事件；事务提交后事件才对 Relay 可见。Outbox 与业务表共享事务边界，但不共享 Kafka 的事务边界。

Outbox 行的核心字段（详见 `META-INF/data-sync/001-bus-outbox.sql`）：

| 字段 | 作用 |
|---|---|
| `id` / `event_id` | 雪花主键及唯一事件标识（`uk_event_id`） |
| `domain` / `tenant_id` / `aggregate_id` | 数据域、租户与聚合主键；`shard = floorMod(aggregate_id, shardCount)` |
| `aggregate_version` | 同一 `(domain, aggregate_id)` 的递增版本；唯一索引 `uk_aggregate_version` |
| `op` / `source` | `CREATE` / `UPDATE` / `DELETE` / `SNAPSHOT`；`CHANGE` / `REPUBLISH` |
| `payload_json` / `schema_version` | 快照 JSON；`2` 表示完整载荷，`3` 表示 ID 模式待回查 |
| `status` / `attempts` / `next_attempt_at` | 投递状态、重试次数与下次可领取时间 |
| `claim_token` / `lease_until` | 领取令牌与行租约到期时间，由 Relay 维护 |
| `is_deleted` | 逻辑删除标记，`SENT` / `DEAD` / 清理后置 1 |

## 2. 为什么需要 Outbox

如果业务事务中直接发送 Kafka，就会出现「事务回滚但消息已发」或「事务提交但消息未发」的双写不一致（详见[Relay 投递机制 §2](/guide/relay#_2-为什么不在业务事务中直接发送-kafka)）。

常见替代方案的分析：

| 方案 | 能否避免幽灵消息与丢消息 | 代价 |
|---|---|---|
| 业务事务内发送 Kafka | 不能 | 缺乏跨资源回滚能力 |
| 事务提交后线程池异步发送 | 进程崩溃即丢 | 纯内存状态不可恢复 |
| **事务内 Outbox + 事务外 Relay** | 能（事件随事务原子提交） | 引入额外表与至少一次投递，消费端需幂等 |
| 数据库 CDC / Binlog 订阅 | 能捕获行变更，但无法表达业务事件与自定义版本 | 额外基础设施、权限与回填复杂度 |

Outbox 解决的是「业务数据变更与事件登记之间的一致性」，并不把 Kafka 包含进数据库事务；因此发送与回写之间仍可能重复投递。

## 3. 写入链路与事务边界

![Outbox 写入事务时序](../public/diagrams/outbox-write-sequence.svg)

三个发布入口的职责差异：

| 入口 | 适用场景 | 关键行为 |
|---|---|---|
| `ChangePublisher` | **业务优先 API**：已知聚合主键，发布整行变更 | `publish` 仅接受 `CREATE` / `UPDATE`，在 PAYLOAD 模式下立刻调用 `DataDomain.loadSnapshot` 读取快照；`delete` 独立入口，不要求业务行存在 |
| `ChangeRecorder` | 已有现成快照或自定义 loader，不想再次查库 | 支持 `record(tenantId, id, op, snapshot)`、`record(tenantId, Map, op)`、`recordReload(...)`；在 `beforeCommit` Lock 后读快照，并按同事务同聚合合并 |
| `BusinessEventPublisher` | 没有业务行对应的轻量业务事件（`eventKey` 作为 `aggregateId`） | 仅限 PAYLOAD 模式（ID 模式抛 `IllegalStateException`）；固定 `op=UPDATE`、`source=CHANGE`，不与同事务其它事件合并 |

三者都要求调用时处于真实数据库事务且同步器激活（`Transactions.requireActive()`），否则抛 `IllegalStateException`。

### 同事务合并与锁顺序

`ChangeRecorder` 通过 `TransactionSynchronizationManager` 绑定事务内缓冲，在 `beforeCommit` 阶段执行：

1. 对同事务同 `(domain, aggregate_id)` 的多次登记合并成一条 Outbox；合并后的操作：最后一次为 `DELETE` 则 `DELETE`，否则包含 `CREATE` 则 `CREATE`，其余为 `UPDATE`。
2. `AggregateVersionLocker.lockVersions()` 按主键去重升序、每批 500 个执行 `INSERT ... ON DUPLICATE KEY UPDATE version = version` 获取版本行写锁但**不递增版本**。固定升序降低并发事务死锁概率。
3. PAYLOAD 模式下读取快照（DELETE 不读），然后 `OutboxWriter` 校验 UTF-8 字节数不超过该域上限（默认 `200 * 1024`，`bus.domain-max-message-bytes.<domain>` 可覆盖），超限在锁版本前抛 `BusinessException`。
4. `AggregateVersionLocker.incrementAndGetBatch()` 执行 `INSERT ... ON DUPLICATE KEY UPDATE version = version + 1` 并读回最新版本，逐行写 `bus_outbox`（每批最多 1000 行）。
5. 版本号与 Outbox 行随业务事务一起提交；只有 `source == CHANGE` 且提交成功后，`RealtimeOverrideTracker` 才记录本进程实时覆盖（`afterCommit`）。

### afterCommit 唤醒

事务提交后，`OutboxNotification.afterCommit()` 做两件事：设置本进程 `WakeupSignal` 代际编号唤醒本域所有分片线程；通过 Redisson `RTopic`（`bus:outbox:{domain}`）广播域名，唤醒其它实例。唤醒失败只记告警：Relay 还会按 `bus.publisher.scan-interval-ms`（默认 1000ms）周期扫描，因此**唤醒丢失只影响时延，不影响正确性**。

## 4. PAYLOAD 与 ID 模式

`bus.payload-mode` 默认 `PAYLOAD`，可用 `bus.domain-payload-modes.<domain>` 按域覆盖。

| | PAYLOAD | ID |
|---|---|---|
| 事务内 `payload_json` | 完整业务快照 JSON | `{}`，仅登记主键与元数据 |
| Outbox `schema_version` | `2` | `3`（待回查标记） |
| Kafka 信封 `schemaVersion` | `2` | `2`（**3 不会出现在 Kafka 中**） |
| 快照读取时机 | 业务事务内（锁版本之后） | 事务提交后，Relay 领取时由 `IdSnapshotHydrator` 回查 `DataDomain.loadSnapshot` |
| 事务耗时与 Outbox 体积 | 较大，快照进入数据库与 Kafka | 事务内写入小，但回查读到的是投递时刻的最新快照 |
| 主要风险 | 大快照触发消息上限或拉长事务 | 回查失败计入可重试失败，可能最终进入死信；实时性要求高的场景需评估 |

**ID 模式为什么要在 Relay 投递前回查快照？** 因为事务内只登记了主键，Kafka 信封仍要求携带 v2 完整快照。`IdSnapshotHydrator.fill()` 对非 DELETE 行按 `aggregateId` 去重、每批 500 调用 `DomainSnapshots.load`；`dataDomain == null`、回查抛异常或快照为 null 均归入 `retryable`，按退避重试直至超过 `maxAttempts` 后进死信。

**DELETE 的实际规则**：`ChangePublisher.delete()` 走 `Operation.DELETE`，不要求业务行仍存在；PAYLOAD 模式合并后为 DELETE 时跳过快照读取；ID 模式与 DELETE 事件的 `payload_json` 均为 `{}`，`IdSnapshotHydrator` 对 DELETE 直接放行不回查。消费端收到 `op=DELETE` 时把镜像表 `is_deleted` 置 1，不做物理删除。

`BusinessEventPublisher` 不支持 ID 模式。

## 5. 为什么需要 aggregate_version

仅依赖 Kafka 分区内顺序仍不足以解决全部一致性问题：

1. **全量回填与实时变更并发**：回填读取的是过去的快照，实时事件随后产生；若回填消息在 Kafka 中晚于实时消息到达，没有版本号就会把新数据覆盖成旧数据。
2. **至少一次投递与重试**：同一事件可能被 Kafka 重复投递， Relay 重试也可能产生重复。
3. **多实例并行**：多个消费 Worker 与 Rebalance 会让不同分区的消息交错到达，跨分区没有全局顺序。
4. **补偿与人工重放**：死信重放保留原 `event_id` 与版本号，若只按 `event_id` 去重，无法正常重放已发送过的事件。

因此每条 Outbox 事件都携带一个在同一 `(domain, aggregate_id)` 内严格递增的整数 `aggregate_version`，由数据库唯一键 `uk_aggregate_version` 与 `bus_aggregate_version` 行锁协同生成。它不是时间戳：时间戳可能冲突、受时钟回拨影响，也无法表达同一事务内的确定递增。

### 生产端如何维护版本

`AggregateVersionLocker` 在 `bus_aggregate_version` 表上以唯一键 `uk_domain_aggregate(domain, aggregate_id)` 做两阶段操作：`ensureRows` 按主键升序加行锁但不递增，`batchUpsert` 在同一事务内 `version = version + 1` 并读回最新值写入 Outbox。并发修改同一聚合的两个事务会在版本行上串行化，避免产生相同版本号。

### 消费端如何按版本决定覆盖

`JdbcChangeWriter` 生成的 `ON DUPLICATE KEY UPDATE` 对每个业务列使用条件表达式：

```sql
aggregate_version = CASE
  WHEN VALUES(aggregate_version) >= COALESCE(aggregate_version, 0)
  THEN VALUES(`aggregate_version`) ELSE aggregate_version END
```

实际规则：

- 新版本 `>` 已存版本：覆盖业务列、`is_deleted`、`occurred_at`、`synced_time` 与版本号；
- 新版本 `<` 已存版本：所有列保持原值，旧消息自动被忽略；
- 新版本 `==` 已存版本：**允许覆盖**，用于同事件重放以及 v1 无版本号消息（默认 0）；
- 已存版本为 `NULL` 时按 0 处理；`aggregate_version` 的赋值必须放在所有 `CASE` 之后，因为 MySQL 从左到右求值；
- `eventId` 不参与镜像表去重，仅用于日志与排查。

与 `DELETE`、`SNAPSHOT`、`CHANGE` 的关系：

- `DELETE`：只置 `is_deleted=1`，保留业务列；同批中 `BatchLatest` 会先把删除前的最新快照落库，再执行删除，因此最终状态为业务列保留、已删除标记、版本为 DELETE 的版本号；旧版本 UPDATE 不能复活已删除行。
- `SNAPSHOT`：来自 `source=REPUBLISH` 的回填事件，携带回填时刻的版本号，与 `CHANGE` 共用同一版本空间与消费端条件写入，旧快照不会覆盖更新的实时变更。

## 6. 异常与边界

- 事务回滚：`bus_outbox` 与 `bus_aggregate_version` 的写入一并回滚，`afterCommit` 不触发，不留幽灵事件。
- 快照超限：PAYLOAD 模式在版本递增与 Outbox 插入之前抛 `BusinessException`，避免超限行入库后进入死信。
- 同事务同聚合不同 `tenantId`：`ChangeRecorder` 抛 `BusinessException`，防止版本与归属错乱。
- ID 模式回查失败：计入可重试失败，超过 `bus.publisher.max-attempts` 后进入死信，不静默丢弃。
- **消息体是整行快照**：需要比较「变更前 → 变更后」时，应在业务侧保存旧状态，或把变化建模为独立事件行。

## 7. 设计取舍

| 选择 | 收益 | 代价 |
|---|---|---|
| PAYLOAD 默认 | 投递链路简单，不依赖提交后回查 | 事务内写快照，大字段场景事务与存储成本高 |
| ID 可选 | 事务内写入轻 | 提交后立即回查可能读到更新的快照，且回查失败会重试/死信 |
| 按主键升序锁版本行 | 降低并发死锁概率 | 热点聚合上的并发写入串行化 |
| 版本相等允许覆盖 | 支持死信重放与旧版兼容 | 同一版本若被构造出不同载荷，后者会覆盖前者 |

## 8. 源码映射

Java 路径相对各模块 `src/main/java/com/datasync/`；SQL 相对生产端模块根目录。

| 源码 | 职责 |
|---|---|
| `starter/outbox/ChangePublisher.java`、`ChangeRecorder.java`、`BusinessEventPublisher.java` | 三个发布入口与事务/参数校验 |
| `starter/outbox/OutboxWriter.java` | 版本递增、分块插入 Outbox、大小校验、实时覆盖标记 |
| `starter/outbox/AggregateVersionLocker.java` | 版本行加锁与批量递增 |
| `starter/outbox/OutboxNotification.java`、`WakeupSignal.java` | `afterCommit` 唤醒与 Redis 广播 |
| `starter/delivery/IdSnapshotHydrator.java` | ID 模式投递前回查快照 |
| `consumer/mirror/JdbcChangeWriter.java`、`BatchLatest.java` | 版本条件 UPSERT 与同批折叠 |
| `src/main/resources/META-INF/data-sync/001-bus-outbox.sql`、`002-bus-aggregate-version.sql` | 表结构、唯一约束与索引 |

下一步：[Relay 投递机制](/guide/relay)解释这些 Outbox 行如何被领取、续租与投递；[消费端幂等与恢复](/guide/consumer-internals)展开版本条件写入的完整消费链路。
