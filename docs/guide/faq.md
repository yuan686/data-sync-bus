# 常见问题 FAQ

## 1. 选型与接入

### 为什么需要 outbox，不直接在业务事务里发 Kafka？

Kafka 发送不在数据库事务中。先写库再发消息，可能"库提交成功但消息发送失败"丢事件；先发消息再写库，可能"消息发出但事务回滚"产生不一致。outbox 把"业务写入 + 待发送事件"放进同一本地事务，事务提交后再由 relay 投递，结合 `event_id` 与聚合版本实现至少一次且幂等。详见[Transactional Outbox 与 aggregate_version](/guide/outbox) 与 [Relay 投递机制](/guide/relay)。

### 生产端和消费端可以部署在同一个服务里吗？

可以。同一个应用可同时引入生产端与消费端 Starter，分别按 `bus.*` 与 `data-sync.consumer.*` 配置。更常见的是拆为两个服务，避免业务与同步相互影响。只写 outbox 而不启动 relay 也是受支持的模式（`bus.outbox.enabled=true` + `bus.enabled=false`）。

### 我只想发通知，不想同步整行数据，需要建镜像表吗？

不需要。可选**可靠通知 Starter**，用 `NotificationHandler` 直接消费域事件并写自己的通知表或登记外部动作；或者生产端用 `BusinessEventPublisher` 发布轻量业务事件，消费端只用 `ChangeHandler` 处理。不要为了通知同步整表。

### `ChangeHandler` 与 `NotificationHandler` 怎么选？

- `ChangeHandler`：轻量回调，**可能重复调用**，适合幂等重算、日志类处理。
- `NotificationHandler`：需要本地去重、事务一致性或外部发送（短信/推送）时使用；框架提供收件箱、意图表、重试、租约与人工处置。详见[可靠通知 Starter](/guide/notification)。

### 生产端一定要 Redis 吗？

完整模式（`bus.enabled=true`）需要 Redisson 做分片锁和唤醒，但不需要单独部署，可复用已有 Redis 或直接提供 `RedissonClient` Bean。只写 outbox 模式（`bus.outbox.enabled=true`）不要求 Redis 与 Kafka。消费端与通知模块不需要 Redis。

## 2. 启动与配置

### 启动报"没有对应的 DataDomain"？

`bus.enabled=true` 且域未被 `bus.relay-domains` 排除时，每个域都必须有一个 `DataDomain` Bean（或其子类/实现）。如果该进程只写 outbox 不承担 relay，改用 `bus.outbox.enabled=true` 或把域排除出 `bus.relay-domains`；使用后者时注意 PAYLOAD 模式回查快照会失败，此时可用 `ChangeRecorder.record(tenantId, id, op, snapshot)` 显式传快照，或用 ID 模式/事件发布。

### 启动报"分片数不一致" / 修改 `shard-count` 启动失败？

`DomainComponents.start()` 会检查该域是否有未完成 outbox 行，其 `shard` 与当前 `shard-count` 计算不一致时拒绝启动。分片数在存在未完成行时不能修改：先确认 `bus_outbox` 没有未完成行（含 `INFLIGHT`），或回退到原分片数。上线前请定好分片数。

### 启动校验报 `lease-ms` 不满足约束？

`bus.publisher.lease-ms` 必须 ≥ 实际 Kafka `delivery.timeout.ms + 5000`，续租参数还需满足 `0 < renew-interval-ms < renew-stale-ms < lease-ms` 和 `renew < lease/2`。调大 `delivery.timeout.ms`（在 `bus.kafka.properties` 覆盖 Kafka 参数）时，需同步调大 `lease-ms`。

### 消费端启动报"最坏退避等待之和 ≥ max.poll.interval.ms"？

`max-attempts` 与 `retry-backoff-max` 组合的最坏退避总时长必须小于 `max.poll.interval.ms`（默认 300 秒）。请调小重试次数/退避上限，或在 `data-sync.consumer.kafka-properties` 中增大 `max.poll.interval.ms`（非保留项）。

### 消费端启动报保留项不可覆盖？

`kafka-properties` 不允许覆盖 `bootstrap.servers`、`group.id`、`enable.auto.commit`、`auto.offset.reset`、`max.poll.records`、`key.deserializer`、`value.deserializer`。这些由 Starter 固定（手动提交、`earliest`、批大小等），如需改变请用对应的 `data-sync.consumer.*` 配置。

### 启动报多个 `DataSource` / 找不到数据源？

生产端：多数据源时配置 `bus.datasource-bean` 指定 outbox 所在数据源，且业务事务必须使用同一数据源（同一 `PlatformTransactionManager`）。消费端：按域配置 `data-sync.consumer.domains.<domain>.data-source`。通知：配置 `data-sync.notification.data-source`。

### 引入通知模块后应用没有启动通知消费？

通知自动配置只在容器中存在至少一个 `NotificationHandler` Bean 时生效。另外 `data-sync.notification.enabled`（默认 true）不能为 false；外发线程还需要至少一个 `NotificationSender` Bean 且 `dispatch.enabled=true`。

### 为什么 `data-sync.consumer.domains.<domain>.enabled` 没开，也看不到告警？

未开启的域不会创建消费线程，`DataSyncConsumers` 仍可注入，其状态为未追平。请确认 `enabled=true` 且同时提供了 `MirrorDefinition` 或 `ChangeHandler`。

### 通知/消费订阅报 group 或 topic 冲突？

通知模块要求每个已启用的订阅使用独立消费组；多个订阅若配置了相同的 Kafka 地址、topic 与 group-id 会在启动时报错。镜像同步域之间同理不要在同一个应用中重复使用相同 group-id 与 topic 组合。

## 3. 机制理解

### 为什么消息可能重复？如何保证幂等？

生产端保证 at-least-once：事务提交与 Kafka 投递之间存在窗口，relay 租约到期、发送响应丢失、重试都可能重复投递。消费端通过聚合版本（`ON DUPLICATE KEY UPDATE` 且仅当新版本 ≥ 已存版本时更新）实现幂等写入；通知通过收件箱唯一键 `(subscriber, domain, event_id)` 防重。生产端写入时同一聚合的版本由 `bus_aggregate_version` 单调递增，重放保留原 `event_id` 与版本。

### 什么是聚合队头阻塞？会影响其他数据吗？

同一 `(domain, aggregateId)` 的 outbox 行按 `aggregate_version` 顺序投递，前一行仍处于待发送、发送中或重试时，后一行不会被领取，保证同一聚合的乱序不会覆盖新数据；不同聚合互不影响。队头进入死信后不再挡住后续版本。若某聚合卡在重试，应优先查看失败原因；死信需人工查因后重放。

### 实时写入与回填并发时，谁覆盖谁？

回填与实时变更共用 Outbox 与递增版本，下游镜像按 `aggregate_version` 条件写入，因此旧快照不会覆盖更新的实时变更（相等版本允许覆盖以支持重放）。`RealtimeOverrideTracker` 仅为本进程减载优化，跨实例最终正确性由 `bus_aggregate_version` 行锁与消费端版本条件写入兜底；回填批次统计的行数只是估算值。详见[全量回填与实时协同](/guide/backfill#_6-回填与实时变更如何协同)。

### 全量回填会产生通知吗？

默认不会。通知模块默认 `include-backfill=false`，`source=REPUBLISH` 或 `op=SNAPSHOT` 的事件只登记跳过。需要时可全局或按订阅开启。

### 严格顺序如何保证？

Kafka 默认以 `aggregateId` 为 key，同一聚合的变更进入同一分区、按发送顺序消费；消费端单线程处理整个批次，批内同聚合通过 `BatchLatest` 折叠后写入。但全局顺序、跨聚合顺序不做保证。通知模块的 `orderingKey` 只保证已提交意图的串行执行，不重排跨分区的上游事件。

### 为什么消费端重试耗尽后是"暂停"而不是"跳过"？

避免在数据库或代码故障时静默丢弃消息。分区暂停后保留位点，修复根因（表结构、数据、代码）后调用 `DataSyncConsumers.resume(domain)` 继续处理。健康检查会转为 DOWN。

### `ChangeRecorder` 与 `ChangePublisher` 的区别？

`ChangePublisher` 按主键在 PAYLOAD 模式下回查快照并记录变更；`ChangeRecorder` 提供更多形式：直接传快照、传 loader、按 map 批量、`recordReload` 重新加载等。`BusinessEventPublisher` 发布非整行业务事件（`eventKey` 稳定标识）。三者的共同要求是必须在业务事务内调用。

### ID 模式（`payload-mode=ID`）是什么？

事务内 outbox 只记录主键与元数据，不写完整快照；提交后 relay 回调 `DataDomain.loadSnapshot` 取最新整行再投递。适合快照较大的域。注意此时 `DomainKey` 的载荷仍会被解码为完整载荷类型，消费端使用方式与 PAYLOAD 模式一致；ID 模式的 `SCHEMA_VERSION_ID=3` 只出现在 outbox 元数据中，Kafka 中的信封仍为 v2。

## 4. 运维与排障

### 如何查看消费是否追平？

注入 `DataSyncConsumers` 调用 `status(domain).isCaughtUp()`，或看指标 `data-sync.consumer.<domain>.caught_up`，或开启 `health-enabled` 查看健康检查 `dataSync`。注意这些基于当前分配的 `lag`，不代表下游业务已处理完。

### 分区暂停了怎么恢复？

修复根因后调用 `DataSyncConsumers.resume(domain)`（镜像同步）或 `NotificationRuntime.resumeConsumer(订阅名)`（通知入站）。外发意图不需要恢复 Kafka 消费，由执行器独立重试；失败/结果不明的意图用 `NotificationService.resolve(intentId)` 或 `cancel(intentId)` 处理。

### 死信怎么处理？

查询待处理死信，修复根因后调用 `DeadLetterService.replay(deadLetterId)`，重放保留原 `event_id`。不要直接改表绕开服务。重放后若再次失败进入死信，同一事件会重新出现在待重放列表中。详见[部署与运维](/guide/operations)。

### 通知一直停在 `UNKNOWN` 或 `FAILED`？

- `FAILED`：渠道明确拒绝或非幂等渠道重试耗尽，需要人工检查内容/配置，处理后 `resolve` 或 `cancel`。
- `UNKNOWN`：无法判断渠道是否受理。非幂等渠道框架不会重发；请到渠道侧按 `intentId` 对账，确认后再 `resolve`；要重新发送需生成新的动作意图。同一 `orderingKey` 的后序动作会被该意图阻塞直到处置。

### 为什么渠道已经发送成功，意图却显示 `UNKNOWN`？

可能是渠道响应超时或返回解析异常，框架按保守策略保留 `UNKNOWN`。若适配器声明幂等重试，框架会按退避重试直至上限。请检查渠道超时设置与 `dispatch.lease` 的关系，并改进适配器的结果分类。

### 指标没有出现？

需要容器内有 `MeterRegistry`（如引入 actuator/micrometer 并启用）；没有时框架使用空实现，不影响功能。指标前缀可配置（生产端 `bus.metrics-prefix`）。消费端/通知按域/订阅展开，注意标签名。

### outbox 表越来越大怎么办？

默认清理任务只做逻辑删除（`bus.cleanup.*`）；如需物理回收空间，由 DBA 按保留期归档或分区表策略处理。不要删除仍有未完成行或被 Kafka 尚未消费期间可能需要的行。

## 5. 开发与文档

### 如何本地运行示例？

见[快速上手](/guide/quick-start)，按步骤导入 DDL、配置环境变量、启动消费端与生产端示例。

### 文档站点如何本地构建与发布？

文档源码在 `docs/`（VitePress）：

```bash
cd docs
npm install
npm run docs:dev      # 本地预览
npm run docs:build    # 构建到 docs/.vitepress/dist
npm run docs:deploy   # 构建并发布到 gh-pages 分支
```

GitHub Pages 源配置为 `gh-pages` 分支根目录，访问地址 `https://yuan686.github.io/data-sync-bus/`。推送到 `master` 后由 GitHub Actions 工作流 `Deploy Docs to GitHub Pages` 自动构建并更新 `gh-pages` 分支；本地仍可用 `npm run docs:deploy` 手动发布作为备用。详细说明见[构建、测试与贡献](/guide/contributing)。

### 如何参与贡献或反馈问题？

在 GitHub 仓库提交 Issue 或 Pull Request，详见[构建、测试与贡献](/guide/contributing)。
