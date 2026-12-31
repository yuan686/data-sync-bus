# 消费端幂等与恢复

消费端的职责不是「把 Kafka 消息写进表」这么简单：它必须在没有数据库事务与 Kafka Offset 原子提交的前提下，抵御重复投递、乱序覆盖、解析失败、数据库故障与 Rebalance。本页解释每一层机制的设计原因与真实执行顺序。

::: tip 核心要点
- **先写库后提交 Offset**：两者不是原子操作；写库在前，Offset 提交失败导致的重投由幂等写入兜住。
- **整批单事务**：一次 poll 的整批消息在单个数据库事务内完成条件 UPSERT（或调用 `ChangeHandler`）。
- **版本条件写入**：`aggregate_version >= 本地版本` 才写入，重复与乱序被挡在写库之前。
- **批次折叠**：镜像写入路径下，同批次内同聚合的多条变更折叠为一次 UPSERT（`ChangeHandler` 收到的仍是原始批次）。
- **失败不丢位点**：重试耗尽后暂停分区并保留位点，人工处理后再恢复，不会跳过消息。
:::

## 1. 线程模型

每个启用域的消费者由 `DataSyncConsumersFactory` 创建 `concurrency` 个 `ConsumerWorker`（默认 1，范围 1..64；`rebuild=true` 时强制为 1）。**每个 Worker 独占一个 `KafkaConsumer` 与一个守护线程**（线程名 `bus-sync-{topic 最后一段}`），在 `loop()` 的 `try (Consumer<String,String> c = consumerFactory.get())` 中持有；发生非预期 `WakeupException` 或 `RuntimeException` 时关闭并重建 consumer。

`ConsumerFactory.factory()` 固定以下 Kafka 配置，且禁止在 `kafka-properties` 中覆盖 7 个保留键（`bootstrap.servers`、`group.id`、`enable.auto.commit`、`auto.offset.reset`、`max.poll.records`、`key.deserializer`、`value.deserializer`）：

| 固定项 | 值 | 原因 |
|---|---|---|
| `enable.auto.commit` | `false` | Offset 必须由业务写入结果驱动，不能由 Kafka 自动提前提交 |
| `auto.offset.reset` | `earliest`（Starter 内核默认） | 避免新消费组错过历史变更；可靠通知入站默认 `latest` |
| `max.poll.records` | `batchSize`（默认 500） | 与单批数据库写入大小对齐 |
| 反序列化器 | `StringDeserializer` | 信封是 UTF-8 JSON 字符串 |

启动预算校验：`maxAttempts` 与 `retryBackoffMax` 计算出的最坏累计退避时间必须小于 `max.poll.interval.ms`（默认 300000ms），否则启动失败，防止重试等待期间被踢出消费组。

## 2. 单批执行链路与事务边界

![消费端幂等写入流程](../public/diagrams/consumer-idempotent-write.svg)

`ConsumerWorker.handle()` 对一次 `poll` 得到的整批消息按如下顺序执行：

1. 计算每个分区的 `firstOffsets`（首条 offset）与 `commit`（末条 offset + 1）；
2. **在数据库事务之外**解析全部记录：`EnvelopeCodec.read` → `PayloadMode.requireCompatible` → 校验信封 `domain` 与订阅域一致 → `Change.of(...)`；失败包装为带 partition/offset/key 的 `IllegalArgumentException`；
3. 调用 `writer.upsertBatch(changes)`——**唯一的数据库事务边界**：
   - 镜像模式：`SnapshotFiller.fill`（ID 模式回查）+ `JdbcChangeWriter.upsertBatch` 在 `TransactionTemplate` 内执行；
   - 若同域还注册了 `ChangeHandler`，工厂在外层再包一层 `PROPAGATION_REQUIRED` 事务：先写镜像，再调用 handler；
   - `ChangeHandler` 收到的是**未折叠的原始批次**，只有 `JdbcChangeWriter` 内部做批次折叠；
4. 步骤 2 或 3 抛 `RuntimeException`：整批失败，按退避重试或暂停（见 §5）；
5. 成功后逐条调用 `ConsumeLogCallback.onReceived`，再调用一次 `onBatch`（仅日志观测，异常被忽略）；
6. `commitSync(commit)` **同步提交 Offset**，在 DB 事务成功之后；提交失败仅告警，依赖版本条件幂等抵御重投；
7. 更新成功状态、连续失败清零与指标。

**先写库还是先提交 Offset？** 必须先写库。若先提交 Offset 再写库，写库失败时消息会永久丢失；先写库再提交 Offset，则可能出现「库已提交、Offset 提交失败」导致重投，这由幂等写入兜住。两者不是原子操作，这是本项目的明确边界。

整体消费循环（含初始化追平与周期检查）如图所示：绿色箭头为写入与位点提交成功路径，红色箭头为整批失败后的回退路径；虚线回到 `poll` 表示 `periodic()` 每秒刷新 lag 与追平状态，不代表重新处理消息。

![ConsumerWorker 消费循环](../public/diagrams/consumer-loop.svg)

## 3. 批次折叠与版本条件 UPSERT

### 为什么需要 BatchLatest

同一批消息中可能出现同一主键的多条变更（例如 `CREATE(v1)` 后紧跟 `DELETE(v2)`）。`BatchLatest` 按主键折叠：

- `latest`：保留 `aggregateVersion` 最大者（相等取后者）；
- `latestSnapshot`：只保留非 DELETE 变更中的最大版本；
- 若 `latest` 是 DELETE 且删除前快照的版本 `>=` DELETE 版本，则丢弃该快照；否则保留。

随后 `JdbcChangeWriter` 将折叠结果按主键升序排序，先批量执行所有 `upserts`（含删除前快照），再批量执行 `deletes`，包在同一个事务中。按主键升序写入使并行消费实例（如 Rebalance 期间的双活）对同批主键的加锁顺序一致，降低死锁概率。因此同批 `CREATE(v1) + DELETE(v2)` 的最终结果是业务列保留创建值、`is_deleted = 1`、`aggregate_version = 2`。

### 条件 UPSERT 的真实规则

`JdbcChangeWriter` 为每个业务列生成条件更新：

```sql
INSERT INTO `T` (`k`, `tenant_id`, `c1`, ..., `is_deleted`, `occurred_at`, `aggregate_version`, `synced_time`)
VALUES (?, ?, ?, ..., ?, ?, ?, NOW(3))
ON DUPLICATE KEY UPDATE
  `c1` = CASE WHEN VALUES(aggregate_version) >= COALESCE(aggregate_version, 0)
              THEN VALUES(`c1`) ELSE `c1` END,
  ...
  `is_deleted` = CASE WHEN VALUES(aggregate_version) >= COALESCE(aggregate_version, 0)
                      THEN VALUES(`is_deleted`) ELSE `is_deleted` END,
  synced_time  = CASE WHEN VALUES(aggregate_version) >= COALESCE(aggregate_version, 0)
                      THEN NOW(3) ELSE synced_time END,
  aggregate_version = CASE WHEN VALUES(aggregate_version) >= COALESCE(aggregate_version, 0)
                           THEN VALUES(`aggregate_version`) ELSE aggregate_version END;
```

规则要点：

- 版本严格小于已存版本：忽略整条消息，旧消息不会覆盖新数据，也不会复活已删除行；
- **版本相等允许覆盖**：支持同一事件重放与 v1 版本 0 的消息；已存版本为 `NULL` 按 0 处理；
- `aggregate_version` 必须最后赋值，因为 MySQL 对 `ON DUPLICATE KEY UPDATE` 从左到右求值；
- **`eventId` 不参与去重**，镜像同步不需要消费端 Inbox 表；
- `DELETE` 的专用 SQL 只更新 `is_deleted = 1`、`occurred_at`、`aggregate_version`、`synced_time`，不物理删除、不清空业务列；业务软删除（`deletedFlag` 返回 1）同样写 `is_deleted = 1`。

`MirrorDefinition` 的五个保留列 `tenant_id`、`is_deleted`、`occurred_at`、`aggregate_version`、`synced_time` 不可被业务列映射覆盖，`deleted` 删除标记是必填项。

## 4. 消费失败、暂停与人工恢复

`RetryPolicy` 使用指数退避 `min(1000 * 2^(failed-1), retryBackoffMax)`；`retry-backoff-max` 只封顶单次等待，不改变尝试次数，`max-attempts`（默认 8，含首次尝试）决定预算。

整批解析或写入失败时：

1. `status.onFailure` 递增 `consecutiveFailures` 并记录 `lastError`，`failedAttempts++`；
2. 仍有预算：`rewind(c, firstOffsets)` 把当前分配分区的位点 `seek` 回失败批首条 → 退避 `sleep(backoff)`（**期间不 poll**）→ 下轮重新拉取同一批；达到 `alert-after-failures`（默认 5）时日志升为 error；
3. 预算耗尽：`suspend` 执行 `rewind` + `c.pause(assigned)`，不提交越过失败记录的位点，**不跳过、不产生消费端死信**；健康检查变为 DOWN；
4. 暂停期间仍持续 `c.poll(pollTimeout)`（默认 100ms），Kafka 对 paused 分区不返回记录，以此维持消费组成员身份；`periodic` 仍刷新 lag；
5. 修复根因后调用 `DataSyncConsumers.resume(domain)`：清除暂停状态、`failedAttempts=0`、`c.resume(c.assignment())`，从保留位点重新处理。

`alert-after-failures` 仅控制日志告警级别，**不是**暂停或健康检查阈值。

## 5. Rebalance 与已处理记录的重复消费

`ConsumerWorker` 注册了三个 Rebalance 回调：

| 回调 | 行为 | 目的 |
|---|---|---|
| `onPartitionsRevoked` | 从 `processed` 取出被收回分区最近成功位点调用 `commitSync`，再清除缓存 | 即使常规 `commitSync` 失败，也可在 Rebalance 时补提 |
| `onPartitionsLost` | 只清除 `processed`，不提交 | 组成员身份已丢失，无法安全提交 |
| `onPartitionsAssigned` | 若当前处于 `suspended`，立即 `c.pause(partitions)` | 防止恢复前越过失败位点 |

由于写库与提交 Offset 不是原子操作，且 Rebalance、宕机、退避重放都会导致已处理记录再次被拉取，**消费端必须假定任何记录都可能重复到达**。镜像表靠版本条件写入、可靠通知靠 Inbox 唯一键分别处理。

## 6. 追平判断（caught up）

「追平」是本仓库特有的业务状态，用于下游对外提供查询前的就绪判断：

- 首次接入且消费组无已提交位点，或 `rebuild=true` 时，`CatchUpTracker.needed(...)` 为真；`rebuild=true` 还会先把位点重置到 `beginningOffsets`；
- 若已提交位点大于分区末尾（topic 删后重建），`aheadOfEnd(...)` 为真；
- 需要追平时，把启动时刻的 `endOffsets` 作为 `target`；此后每秒比较整个消费组在该 topic **全部分区**上的 `committed` 与 `beginningOffsets`，`committed >= end` 即达成，调用 `status.markCaughtUp()`；
- 消费组已有位点且不需要追平时，启动时直接标记已追平。

`SyncStatus.caughtUp` 只会从 `false` 变为 `true`，**永不回退**。因此 `caughtUp = true` 表示「启动时的历史目标已追上」，不代表当前 `lag = 0` 或所有消息已处理完。`SyncHealthIndicator` 需显式开启 `data-sync.consumer.health-enabled=true`，暂停时 DOWN、未追平时 DOWN、短暂重试失败但仍在预算内不改变健康状态。

## 7. 设计取舍与边界

| 设计 | 收益 | 代价 |
|---|---|---|
| 独立 KafkaConsumer + 手动提交 | 故障隔离、写入成功才推进位点 | `concurrency` 个消费者实例资源开销；DB 与 Offset 非原子 |
| 整批事务 + 版本条件写入 | 高吞吐、无消费端 Inbox 即可幂等 | 批内一条毒消息会导致整批重试；`ChangeHandler` 须自行幂等 |
| 失败暂停而非跳过 | 不静默丢数据，保留位点等待修复 | 需要人工监控与 `resume` |
| 仅 MySQL 条件 UPSERT | 单条 SQL 完成幂等与乱序过滤 | 依赖 `VALUES(col)`、`ON DUPLICATE KEY UPDATE` 等 MySQL 语法 |

## 8. 源码映射

路径相对 `data-sync-consumer-spring-boot-starter/src/main/java/com/datasync/consumer/`。

| 源码 | 职责 |
|---|---|
| `runtime/ConsumerWorker.java` | 消费循环、解析/写入/位点提交顺序、重试与暂停、Rebalance 监听、追平周期检查 |
| `runtime/ConsumerFactory.java`、`config/DataSyncConsumersFactory.java` | Kafka 固定配置与校验、镜像/自定义写入器装配、事务包装 |
| `runtime/RetryPolicy.java`、`runtime/CatchUpTracker.java`、`runtime/DataSyncConsumers.java` | 退避策略、追平目标判定、域级启停与 `resume` 入口 |
| `mirror/BatchLatest.java`、`mirror/JdbcChangeWriter.java`、`mirror/SnapshotFiller.java` | 批次折叠、版本条件 UPSERT/DELETE、ID 模式回查 |
| `change/Change.java`、`change/ChangeHandler.java` | 解析后的不可变变更与自定义处理契约 |
| `monitoring/SyncStatus.java`、`SyncHealthIndicator.java`、`SyncMeters.java` | 追平/暂停状态、健康指示与 Micrometer 指标 |

接入与完整配置见[消费端 Starter](/guide/consumer)；版本生成侧见[Transactional Outbox 与 aggregate_version](/guide/outbox)；通知场景的事务去重见[Inbox 与 Notification Intent](/guide/inbox)。
