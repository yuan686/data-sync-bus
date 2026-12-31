# 全量回填与实时协同

全量回填（代码中的 **Republish / Backfill**）负责把某一时刻已有的业务表快照重新生成一遍变更事件，用于下游新建镜像、历史数据修复或补数。它不另起一条发送通道，而是把回填快照写进同一张 `bus_outbox`，由 [Relay](/guide/relay) 统一投递。

::: tip 核心要点
- **复用同一链路**：回填快照写进同一张 `bus_outbox`，由同一个 Relay 投递，不做第二套发送通道与状态机。
- **三级游标分块**：「租户 → 范围 → 主键」游标分块读取，断点保存在批次表，可暂停、可恢复。
- **为实时让路**：`source=REPUBLISH`、`op=SNAPSHOT` 标记 + 领取优先级，回填天然排在实时变更之后。
- **旧不盖新**：版本锁与消费端版本条件写入保证旧快照不会覆盖更新的实时数据。
- **限流保护**：夜间窗口、速率与背压控制，避免回填压垮数据库与 Kafka。
:::

## 1. 为什么需要全量回填

只靠实时变更无法覆盖以下场景：新接入的下游需要从零建立全量镜像；消费端镜像表因故障或运维操作丢失了一段时间的数据；历史数据被直接修表或规则变更需要重新下发。

回填要解决的不是「把表读出来」这么简单，而是三个并发与可靠性问题：

1. 不能一次性把整表加载进内存，也不能用一条大 SQL 直接发 Kafka——那样既没有断点，也无法与实时变更协同；
2. 回填期间业务仍在持续写入，旧快照不能覆盖新数据；
3. 回填不能挤占实时变更的投递资源或压垮数据库与 Kafka。

## 2. 为什么复用 Outbox 与 Relay

| 替代思路 | 问题 |
|---|---|
| 一次性大 SQL 读出后直接发 Kafka | 无持久化进度，进程崩溃只能重头再来；绕过 Outbox 后会失去重试、死信与至少一次投递保障 |
| 回填独立写一张队列表与独立发送线程 | 与实时事件存在两套状态机、限流与幂等规则，且更难保证同一聚合的版本顺序 |
| **回填写 `bus_outbox` + 复用 Relay**（本项目） | 断点保存在批次表，事件经过同一版本锁、同一 Relay 分片队列与同一消费端幂等写入 |

具体做法：`BackfillPageWriter.writeSnapshot()` 在单个事务中先按主键升序锁 `bus_aggregate_version`，再写 Outbox 行：`op = SNAPSHOT`、`source = REPUBLISH`、`traceId = null`、PAYLOAD 模式读当前快照、ID 模式写 `{}`。Relay 的领取优先级把首次回填排在实时变更之后，因此回填天然为实时流量让路。

## 3. 批次类型与状态机

![全量回填与实时事件协作](../public/diagrams/backfill-realtime.svg)

批次表 `bus_republish_batch` 的 `trigger_type` 区分两类批次：

| 类型 | 触发方式 | 特点 |
|---|---|---|
| `MANUAL` | 业务调用 `RepublishService.createManual(tenantId, request)`（示例通过 `/api/v1/republish` 暴露） | 支持 `scopeIds`（最多 500）与 `nightOnly`；**仅遍历指定单个租户**，不跨租户 |
| `SCHEDULED` | `DomainScheduler` 按 `bus.republish.cron`（默认 `0 0 1 * * ?`）调用 `BackfillExecutor.createScheduledBatch()` | `night_only=1` 恒定；若已有未完成定期批次或 `interval-days`（默认 30）内已有完成批次则跳过 |

`BatchStatus` 有 5 个状态：

```text
WAITING(0) ──pick──▶ RUNNING(1) ──完成──▶ DONE(3)
                        │  ├──窗口外 / 空步数超限──▶ PAUSED(2)
                        │  └──写页异常达 max-fail-count──▶ FAILED(4)
PAUSED(2) / WAITING(0) ──selectNext──▶ RUNNING(1)
```

`RepublishService.createManual` 中 `nightOnly` 只有显式传 `false` 才设为 0，默认开启夜间限制；`watermarkStart` 记录建批时刻，`totalCount` 只是建批时的估算值，不代表最终写入条数。表里的 `snapshot_id` 字段目前不参与回填执行。

## 4. 三级游标与分块写入

回填进度保存在 `bus_republish_batch` 的三个游标字段中，按层级推进：

```text
cursor_tenant_id  ──▶  cursor_scope_id  ──▶  cursor_aggregate_id
      租户                 业务范围                 主键位置
```

`BackfillPageWriter.writePage()` 的执行逻辑：

1. 每页大小 `chunk = max(1, min(page-size, rate-per-second))`（默认 `page-size=1000`、`rate-per-second=50`，即每页 50 条），单页写入与游标推进包在同一个 `TransactionTemplate` 中；
2. 按游标读取 `dataDomain.pageIds(tenantId, scopeId, afterId, limit)`；范围为空则 `nextScope` 并重置 `afterId`，租户遍历完则 `nextTenant`；
3. `writeSnapshot()` 过滤本进程实时覆盖的主键，锁版本，再调用 `OutboxWriter.write(...)` 写入 `SNAPSHOT` 行；
4. `batchMapper.advance(...)` 在同一事务中推进 `cursor_aggregate_id` 为当前页最后一个主键、`written_count += written`、`fail_count = 0`；
5. 连续空步数达到 `MAX_EMPTY_STEPS = 1000` 时保存当前游标并置 `PAUSED`，避免空范围循环长期占用执行线程；范围全部耗尽后置 `DONE`。

**中断恢复**：批次游标与 Outbox 写入在同一数据库事务里提交，因此进程宕机后不会丢失已写入页的进度；下次 `selectNext` 会选出 `WAITING` / `RUNNING` / `PAUSED` 批次继续执行，并对同域其它 `RUNNING` 批次调用 `pauseRunning` 保证单域同一时刻只推进一个批次。

## 5. 夜间窗口、速率、背压与失败上限

`BackfillExecutor` 用 `runBudgetMs`（默认 60000ms）控制单次 `tick` 的执行预算，避免长时间占用线程：

| 控制项 | 配置与默认 | 实际行为 |
|---|---|---|
| 夜间窗口 | `bus.republish.window-start=01:00`、`window-end=07:00`、`zone=Asia/Shanghai` | `start < end` 表示 `[start, end)`；`start > end` 或 `start == end` 表示跨天/全天窗口。窗口外将 `night_only=1` 的 `RUNNING` 批次置 `PAUSED`，但 `night_only=0` 的手动批次仍可执行 |
| 速率限制 | `bus.republish.rate-per-second=50` | 单页大小受其限制；每页后按 `written * 1000 / ratePerSecond - elapsed` 休眠 |
| 背压 | `bus.republish.backpressure=5000` | 选出批次后检查 `countPendingBySource(domain, "REPUBLISH")`，超过阈值则本轮停止写入，让 Relay 先消化积压 |
| 失败上限 | `bus.republish.max-fail-count=3` | 写页异常累计 `fail_count`，达到上限将批次置 `FAILED` 并记录 `last_error`；未达上限保留原状态等待下轮重试 |
| 分布式锁 | `bus:republish:{domain}`、`bus:republish:{domain}:create` | `lock.tryLock()` 无参（看门狗续期），抢锁失败直接返回；不需要 Redis 额外配置 |

## 6. 回填与实时变更如何协同

这是回填最容易出错的地方。假设回填在 `t0` 读到某商品快照版本 10，业务在 `t1` 把该商品更新到版本 11 并写入实时 Outbox，而回填的 `SNAPSHOT(v10)` 在 `t2` 才被 Relay 投递：

- **跨实例最终正确性由版本条件写入兜底**：消费端 `JdbcChangeWriter` 仅在 `VALUES(aggregate_version) >= COALESCE(aggregate_version, 0)` 时更新镜像行，因此 `SNAPSHOT(v10)` 不会覆盖已写入的 `CHANGE(v11)`；
- **生产端版本锁**：`BackfillPageWriter` 写回填行前调用 `OutboxWriter.lockVersions`，与实时事务在 `bus_aggregate_version` 上行锁协调版本分配；
- **本进程减载**：`RealtimeOverrideTracker` 记录本 JVM 在实时 `CHANGE` 事务 `afterCommit` 后覆盖过的主键（有界 `MAX_ENTRIES = 10000`，按插入顺序淘汰），`writeSnapshot()` 用 `overridesSince(domain, watermarkStart)` 跳过这些主键，减少无意义的回填行；批次结束时 `clear(domain)`。

::: warning 不要夸大 RealtimeOverrideTracker
`RealtimeOverrideTracker` 仅是**单进程内的优化机制**：它不跨 JVM 共享、容量有上限、也可能因进程重启而丢失。跨实例的最终一致性不能依赖它，必须由 `bus_aggregate_version` 行锁、Outbox 递增版本与消费端版本条件写入共同兜底。
:::

同时，Relay 领取的三级优先级让 `CHANGE` 先于首次 `REPUBLISH` 投递，进一步缩短实时变更的时延。

## 7. 异常与恢复

| 场景 | 行为 |
|---|---|
| 回填进程崩溃 | 已提交页的游标与 Outbox 行一致；其它实例或未完成批次重新 `RUNNING` 从游标继续 |
| 写入页异常 | 事务回滚、游标不推进；累计失败次数达到 `max-fail-count` 置 `FAILED`，人工查因后可重新创建批次或调整状态 |
| 数据库 / Kafka 积压 | 背压阈值触发后停止写新页；Relay 消化后下轮继续 |
| 夜间窗口结束 | `night_only=1` 的批次置 `PAUSED`，窗口重新开启后继续；`night_only=0` 的手动批次不受限制 |
| 回填事件被下游通知消费 | 默认 `include-backfill=false`，可靠通知只登记 Inbox 跳过；普通 `ChangeHandler` 需自行过滤 `source=REPUBLISH` 或 `op=SNAPSHOT` |

注意：`OutboxCleaner` 与回填游标逻辑使用 JVM `LocalDateTime.now()`，而 Relay 租约使用数据库 `NOW(3)`；跨节点部署时保持各节点时钟同步可减少边界歧义。

## 8. 设计取舍

| 设计 | 收益 | 代价 |
|---|---|---|
| 三级游标分块 | 内存有界、断点可恢复、可按范围精准补数 | `DataDomain` 必须实现 `nextTenant` / `nextScope` / `pageIds`，租户级域与全量域遍历路径不同 |
| 回填复用 Outbox/Relay | 一套重试/死信/幂等语义，版本顺序统一 | 回填高峰会与实时事件竞争 Outbox 容量，需背压与速率控制 |
| 夜间窗口默认开启 | 降低业务高峰影响 | 手动批次也默认 `nightOnly=true`，需显式设 `false` 才能立即执行 |
| 进程内 Override 减载 | 减少重复回填行 | 不能承担跨实例正确性，仍需消费端版本条件 |

## 9. 源码映射

| 源码 | 职责 |
|---|---|
| `data-sync-common/.../republish/RepublishRequest.java`、`RepublishBatchView.java` | 手动回填请求与批次视图 DTO |
| `starter/republish/RepublishService.java` | 手动建批、批次查询与租户校验 |
| `starter/republish/BackfillExecutor.java` | 定期建批、调度 tick、窗口判断、背压、限速、失败收敛 |
| `starter/republish/BackfillPageWriter.java` | 三级游标遍历、分页锁版本、写 SNAPSHOT 行、推进游标 |
| `starter/republish/RealtimeOverrideTracker.java` | 进程内实时覆盖减载（有界 10000 条） |
| `starter/config/DomainScheduler.java` | 按 cron 触发建批与周期 tick |
| `starter/resources/META-INF/data-sync/005-bus-republish-batch.sql`、`.../RepublishMapper.xml` | 批次表与 `selectNext` / `advance` / `pauseRunning` SQL |

配置参考见[生产端 Starter §回填配置](/guide/producer)；API 示例见[手动重发接口](/api/data-sync-example-producer/republish)。
