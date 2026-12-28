# 扩展开发指南

`data-sync-bus` 的设计目标是"核心足够小、边界清楚、扩展靠 Bean 与接口而非改源码"。本页从**全局视角**梳理跨模块的扩展点、常见扩展场景与反模式，具体模块的细节请结合对应章节阅读：

- [生产端 Starter](/guide/producer)：数据域、发号器、Redisson、Kafka Producer、死信服务等
- [消费端 Starter](/guide/consumer)：镜像表、`ChangeHandler`、日志回调、监控替换
- [可靠通知 Starter](/guide/notification)：渠道适配器、多订阅、人工处置

## 1. 如何选择扩展路径

```text
要扩展什么？
├─ 新增业务数据的同步 / 通知
│   ├─ 整行变更同步 ────────▶ 新 DomainKey + 载荷类；生产端 DataDomain，消费端 MirrorDefinition
│   ├─ 业务事件（非整行）──▶ BusinessEventPublisher + 消费端 ChangeHandler
│   └─ 外部通知（短信/推送）▶ NotificationHandler + NotificationSender
├─ 替换 / 定制框架组件
│   ├─ 发号器 / 锁 / Producer / 死信 ─▶ 定义同类型 Bean 覆盖生产端默认实现
│   ├─ 表结构 / 列 / 索引 ────────────▶ 调整 DomainKey 或 MirrorDefinition，由 schema 初始化处理
│   ├─ 写库行为 ──────────────────────▶ 自定义 ChangeHandler 或 writer=custom
│   └─ 渠道 / 订阅 ───────────────────▶ NotificationSender / NotificationSubscription
└─ 跨进程 / 系统集成 ────────────────▶ 使用 Kafka topic bus.v1.{domain} 与线协议自行消费
```

| 需求 | 推荐做法 | 避免 |
|---|---|---|
| 新增一个需要同步的业务表 | 新 `DomainKey` + 载荷类 + `TenantDataDomain`/`DataDomain` + 消费端 `MirrorDefinition` | 复用已有域的 topic 或混用载荷类型 |
| 同步同时需要业务通知 | 同域上同时声明 `MirrorDefinition` + `ChangeHandler`，或改用可靠通知 Starter | 在 `MirrorDefinition` 之外手工再写一次业务表 |
| 纯事件通知（无整行同步） | 生产端 `BusinessEventPublisher` 发事件，消费端 `ChangeHandler` 或 `NotificationHandler` | 为了发一条通知去建整表镜像或伪造快照行 |
| 站内信/待办 | 可靠通知 Starter 的 `NotificationHandler`（只建收件箱） | 在普通 `ChangeHandler` 中自己写 `event_id` 去重表 |
| 短信/邮件/推送 | 可靠通知 Starter：`NotificationHandler` 登记动作 + `NotificationSender` 适配渠道 | 在处理器内同步调用渠道 API |
| 自定义主键生成、分布式锁、Kafka Producer | 注册同类型 Bean 覆盖默认实现 | 直接 new 或静态持有绕过 Spring 容器 |
| 只做部分字段同步、换表名 | 通过 `MirrorDefinition` 指定列映射与表名 | 改框架默认表名 |
| 生产/消费拆分部署 | 写进程用 `bus.outbox.enabled=true`（或用 `bus.relay-domains` 排除域）；独立 relay 进程用 `bus.enabled=true` + `bus.relay-domains` 指定目标域 | 多个进程随意修改分片数 |

## 2. 扩展点清单

### 2.1 公共模块（`data-sync-common`）

| 扩展点 | 类型 | 说明 |
|---|---|---|
| `DomainKey<P>` | 值对象 | 数据域标识（正则 `[A-Za-z0-9_-]{1,32}`）、topic、消息上限、载荷类型等契约；各模块以它关联事件类型 |
| `MessageEnvelope<P>` | 线协议 | v2 信封，所有集成方按此解析；不兼容变更需升 `schemaVersion` |
| `EnvelopeCodec` | 编解码工具 | 自有 Jackson 配置，忽略未知字段、ISO 日期；消费端与生产端共用 |
| `Operation` / `ChangeSource` / `PayloadMode` | 枚举 | 操作类型、变更来源、载荷模式 |
| `BusConstants` | 常量 | 分片、批量、并发、重试等硬限制 |
| `SnowflakeIdGenerator` | 工具类 | 可被自定义 Bean 替换（见 2.2） |

`data-sync-common` 不包含 Spring 自动配置，不绑定数据库、Kafka 或 Redis，可以在自定义集成中直接作为库使用。

### 2.2 生产端扩展点

| 扩展点 | 方式 | 说明 |
|---|---|---|
| 数据域 | 实现 `DataDomain<P>` 或继承 `TenantDataDomain<P>` 并注册 Bean | 完整模式（非 write-only）必须提供；`loadSnapshot` 必须同数据源、只读、无远程调用且能读到逻辑删除行 |
| 快照读取 | 实现 `TenantSnapshotReader<P>` + MyBatis XML | 租户级数据域推荐方式；注意 MyBatis-Plus 租户插件下需 `@InterceptorIgnore(tenantLine = "true")` |
| 发号器 | 注册 `SnowflakeIdGenerator` Bean（`@ConditionalOnMissingBean`） | 多实例部署必须保证 workerId/datacenterId 唯一；否则事件 ID 可能冲突 |
| 分布式锁 | 注册 `RedissonClient` Bean | 默认按 `spring.data.redis.*` 创建；已有 Redisson 时直接复用 |
| Kafka 客户端 | 注册 `Producer<String, String>` Bean（Bean 名 `busKafkaProducer` 或按配置） | 需符合 starter 对 `acks`、`delivery.timeout` 等的校验；可通过 `bus.kafka-properties` 注入 SASL/SSL 等 |
| 事务模板 | 注册名为 `busTransactionTemplate` 的 `TransactionTemplate` | 框架用它在独立事务中写 outbox；绑定数据源模式另有 `busBoundTransactionTemplate` |
| 死信服务 | 注册 `DeadLetterService` Bean | 可自定义重放策略、增加审计；默认保留原 `event_id` |
| 发布入口 | 注入 `ChangePublisher` / `ChangeRecorder` / `BusinessEventPublisher` | 业务代码只通过这些入口写 outbox，不直接写表 |
| 回填触发 | 调用 `DomainRegistry.republishService(domain)`（或注入 `RepublishService`） | 手动回填、定期回填由业务或调度触发；HTTP 接口由接入方自行暴露并鉴权 |
| 清理策略 | 配置 `bus.cleanup.*` 或在业务中调用 `OutboxCleaner` | 默认逻辑删除过期 outbox 行；物理归档需自行实现 |

### 2.3 消费端扩展点

| 扩展点 | 方式 | 说明 |
|---|---|---|
| 镜像定义 | 注册 `MirrorDefinition<P>` Bean | 指定表名、主键列、列映射、删除标记列、DDL/索引；保留列不可覆盖 |
| 写入器 | 设 `writer=custom` 或注册自定义 `ChangeHandler` | 默认 `JdbcChangeWriter` 使用版本条件 `ON DUPLICATE KEY UPDATE`；定制写库逻辑时保留幂等 |
| 变更处理器 | 注册 `ChangeHandler<P>` Bean | 在镜像写入后（jdbc+handler）或独立（仅 handler）执行；**可能重复调用**，必须幂等 |
| 消息日志回调 | 注册 `ConsumeLogCallback` Bean | 替换默认日志输出，可接入业务审计或告警系统 |
| 健康与监控 | 提供自定义 `HealthIndicator` 或替换 Bean 名 `dataSync` | `SyncHealthIndicator` 默认注册；指标前缀 `data-sync.consumer.<domain>` |
| 生命周期控制 | 注入 `DataSyncConsumers` | `status/statuses/start(domain)/stop(domain)/resume(domain)`；用于管理面板、运维接口 |
| 多数据源 | 在 `data-sync.consumer.domains.<domain>` 下指定数据源 Bean | 配置与 DataSource Bean 命名匹配 |

### 2.4 可靠通知扩展点

| 扩展点 | 方式 | 说明 |
|---|---|---|
| 订阅 | 注册 `NotificationHandler<P>` Bean，内含 `NotificationSubscription.of(name, domain)` | 订阅名稳定且唯一；只有存在处理器时通知模块才启动 |
| 动作登记 | 处理器内调用 `actions.enqueue(new NotificationAction(...))` | 仅登记，不发送；同一事件内 key 唯一 |
| 渠道适配器 | 实现 `NotificationSender` Bean | 按渠道语义返回 `DeliveryResult` 四类结果 |
| 人工处置 | 注入 `NotificationRuntime.notifications()` 提供的 `NotificationService` | 挂到自己的鉴权与审计接口后暴露 `status/resolve/cancel` |
| 消费恢复 | 注入 `NotificationRuntime` 调用 `resumeConsumer(name)` / `consumerStatuses()` | 与镜像同步的 `DataSyncConsumers` 相互独立 |
| 订阅级配置 | `data-sync.notification.subscriptions.<name>.*` | 覆盖 topic、group、起点、回填开关、启停 |

## 3. 自定义渠道适配器完整示例

```java
@Configuration
public class PushSenderConfiguration {

    @Bean
    NotificationSender pushSender(PushClient pushClient, ObjectMapper objectMapper) {
        return new NotificationSender() {
            @Override
            public String channel() {
                return "push";
            }

            @Override
            public boolean supportsIdempotentRetry() {
                return true;
            }

            @Override
            public DeliveryResult send(NotificationTask task) {
                PushPayload payload;
                try {
                    payload = objectMapper.readValue(task.payloadJson(), PushPayload.class);
                } catch (Exception e) {
                    return DeliveryResult.permanent("载荷无法解析");
                }
                try {
                    PushReceipt receipt = pushClient.send(task.intentId(), payload);
                    if (receipt.accepted()) {
                        return DeliveryResult.delivered(receipt.messageId());
                    }
                    if (receipt.rateLimited()) {
                        return DeliveryResult.retryable("渠道限流");
                    }
                    return DeliveryResult.permanent("渠道拒绝：" + receipt.reason());
                } catch (PushClient.TimeoutException e) {
                    return DeliveryResult.unknown("推送网关超时");
                } catch (PushClient.ConnectException e) {
                    return DeliveryResult.retryable("连接失败，未提交");
                }
            }
        };
    }
}
```

要点：

- `supportsIdempotentRetry=true` 仅在渠道确实按 `task.intentId()` 去重时声明；否则超时只能保留 `UNKNOWN` 等人工对账。
- 网络异常要区分"请求可能已到达渠道"（`unknown`）和"连接阶段失败"（`retryable`），不要把一切异常都当作可重试。
- `permanent` 通常对应 4xx 类型的确定性错误；不要把渠道临时故障误判为永久失败，否则意图会停在 `FAILED` 需人工处理。
- 适配器内部不要再做无限重试或睡眠等待，把重试节奏交给框架的退避与租约。

## 4. 典型扩展场景

### 4.1 新增一个数据同步域

1. 在生产端与服务端共享的契约模块中定义 `DomainKey<Product>`（固定域名字符串，topic 默认 `bus.v1.{domain}`）与载荷类 `Product`。
2. 生产端：实现 `DataDomain<Product>`（或 `TenantDataDomain` + `TenantSnapshotReader`），注册 Bean；在业务事务中调用 `ChangePublisher`/`ChangeRecorder`。
3. 生产端配置 `bus.domain` 或 `bus.domains` 开启该域，按需配置 `payload-mode`、分片数。
4. 消费端：注册 `MirrorDefinition<Product>`（表名、主键列、列映射、删除标记、索引）。
5. 消费端配置 `data-sync.consumer.domains.<domain>.enabled=true` 与对应主题/组。
6. 验证镜像表结构与版本列是否由 `schema-update` 创建或已由 DBA 执行 DDL。

### 4.2 只发业务事件（不建镜像）

- 生产端定义 `DomainKey<OrderEvent>` 与事件载荷，使用 `BusinessEventPublisher.publish(domain, tenantId, eventKey, event)` 在当前事务内追加事件，事务提交后由 outbox 投递。
- 消费端只注册 `ChangeHandler<OrderEvent>`，**不要**为该域声明 `MirrorDefinition`，也不需要数据源；或使用可靠通知 Starter 的 `NotificationHandler` 获得事务与防重保证。
- 注意 `BusinessEventPublisher` 不要求 `DataDomain` 提供整行快照（事件即载荷），`payloadMode` 应使用 `PAYLOAD`；同时保持事件载荷的向后兼容。

### 4.3 自定义写库逻辑

- 若只是需要附带额外业务表写入、审计或加字段，用 `MirrorDefinition` 的 `writer=jdbc` + `ChangeHandler`（处理器在镜像写入之后执行）。
- 若镜像表结构无法用默认 `JdbcChangeWriter` 表达（如分库分表路由、复杂列转换），设置 `writer=custom` 并只注册 `ChangeHandler` 自行写入；此时必须自行实现基于 `aggregateVersion` 的版本条件更新保证幂等。
- 无论哪种方式，处理器都应过滤 `Operation.DELETE`、`ChangeSource.REPUBLISH` / `Operation.SNAPSHOT`（除非确实要处理回填）。

### 4.4 拆分 relay 进程

- 业务进程只写 outbox、不启动投递线程；单独部署 relay 进程（可多实例共享分片锁）执行投递、回填与清理。
- relay 进程需要与生产端相同的 `DataDomain`（尤其 ID 模式需要读取快照）、数据源、Redisson 与 Kafka 配置。
- 同一域的 `payload-mode`、`shardCount` 等配置在写进程和 relay 进程必须一致，否则会触发启动校验失败（如 outbox 还有未关闭行时分片数变化会被拒绝）。
- 拆分后写进程仍可使用 `ChangePublisher`/`ChangeRecorder`；`DomainGuard` 会校验仅写模式下的配置合法性。

### 4.5 运维接口

框架不暴露 HTTP 接口，接入方应自行在受鉴权的管理接口后封装：

- 生产端：`DomainRegistry` 查询域状态、调用 `startDomain/stopDomain`；注入 `RepublishService` 触发手动回填/查询批次；注入 `DeadLetterService` 查询与重放死信（需校验死信归属）。
- 消费端：注入 `DataSyncConsumers` 查询状态、恢复暂停的域。
- 通知：注入 `NotificationRuntime` 查询订阅状态、恢复暂停订阅，通过 `NotificationRuntime.notifications()` 查询/确认/取消意图。

### 4.6 多数据源

- 生产端：`bus.datasource-bean` 指定绑定数据源模式，或使用默认单数据源；多数据源下需明确 outbox 表所在库与业务库的关系。
- 消费端：`data-sync.consumer.domains.<domain>.data-source` 指定该域使用的 DataSource Bean 名。
- 通知：`data-sync.notification.data-source` 指定收件箱与意图表所在数据源。

## 5. 反模式

| 反模式 | 问题 | 正确做法 |
|---|---|---|
| 在业务事务外写 outbox / 先写库再调 Kafka | 丢失原子性，业务回滚会留下错误事件或丢事件 | 业务写入与 `ChangePublisher`/`ChangeRecorder`/`BusinessEventPublisher` 放在同一事务 |
| 在一个域里混放多种载荷结构 | 消费端反序列化失败、无法演进 | 一个域对应一种稳定的载荷结构 |
| 修改已上线域的 `shardCount` | 已有未关闭 outbox 行会拒绝启动；强行修改会导致分片错乱 | 上线前确定分片数；需要变更时先排空 outbox 再改 |
| 在 `NotificationHandler` 中调用远程渠道 | 外部副作用进入可回滚事务，失败阻塞分区 | 只 `actions.enqueue`，由 `NotificationSender` 在事务外发送 |
| `ChangeHandler` 未做幂等就写表 | 重试、rebalance 或位点提交失败会重复写入 | 用版本列/唯一键/UPSERT；或迁移到可靠通知 |
| 忽略失败返回 `unknown`，或所有异常都返回 `retryable` | 非幂等渠道会重复发送 | 按渠道语义严格分类结果 |
| 直接修改 `bus_notification_intent` 或 `bus_outbox` 表状态 | 破坏租约、排序与审计 | 使用官方服务和 API |
| 把大对象塞进事件载荷 | 超出消息大小上限、下游解析与存储压力大 | 只同步下游需要的字段；大文件走对象存储，事件中放引用 |
| 为通知而同步整表快照 | 浪费带宽、放大回填与 Kafka 压力 | 用 `BusinessEventPublisher` 发轻量事件 |
| 自建 `event_id` 去重表 | 重复造轮子且易漏掉回滚场景 | 可靠通知内建收件箱 |
| 把 `data-sync` 示例中的账号密码/令牌写进代码 | 泄露凭据 | 用环境变量或密钥管理 |

## 6. 扩展时的兼容性要求

- **线协议兼容**：新增字段需可被旧消费端忽略（`EnvelopeCodec` 忽略未知字段）；不要删除或改变已有字段语义；不兼容变更提升 `schemaVersion`。
- **载荷演进**：载荷类新增字段应为可选或提供默认值；消费端升级前确保旧数据可被新类反序列化。
- **订单/版本连续性**：不要重置或复用已删除的 `event_id`；死信重放保留原 `event_id` 是为了幂等。
- **订阅名/消费组稳定**：通知订阅名、镜像消费组一旦投入生产不要改名，否则防重与位点都会失效。
- **向后兼容的配置变更**：调低 `dispatch.max-attempts`、缩小租约等可能改变在途意图/outbox 行的最终状态，先在测试环境验证再灰度。
