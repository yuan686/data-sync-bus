# 项目总览

`data-sync-bus` 是一组面向 Spring Boot 3 的业务变更总线 Starter：业务在同一个数据库事务里写业务表并登记变更，starter 把变更可靠投递到 Kafka；下游服务订阅后，既可以**同步数据**（写镜像表），也可以**发送消息通知**。两条路径共用同一条可靠链路，区别只在消费端如何处理消息。

## 为什么需要它

在没有这层封装时，业务服务通常要自己处理下面这些问题：

| 常见问题 | 本项目的处理方式 |
|---|---|
| 业务事务回滚，但 MQ 消息已经发出 | 变更登记在同一个本地事务内写入 `bus_outbox`，回滚时一起回滚 |
| 业务提交成功，但发送 MQ 失败导致丢消息 | 提交后由 relay 轮询领取 outbox 并投递，失败按退避重试 |
| 多实例并发投递同一聚合，导致乱序覆盖 | `aggregateId` 作为 Kafka key；同聚合版本严格递增且只允许队头先发 |
| 消息重复投递，下游镜像表被旧数据覆盖 | 消费端按 `aggregate_version` 条件写入，旧版本自动跳过，无需 inbox 表 |
| 补数据与实时变更互相覆盖 | 共用同一套版本流；跨实例最终正确性由 `bus_aggregate_version` 行锁与消费端版本条件写入兜底，`RealtimeOverrideTracker` 仅用于本进程减载 |
| 失败消息阻塞整个分区且无人知晓 | 有界重试后转死信表并告警；消费端耗尽后暂停分区并保留位点，可人工恢复 |
| 通知发送需要本地防重与渠道重试 | 可选可靠通知模块提供事务收件箱、通知意图状态机、租约与人工处置入口 |

## 核心概念

| 概念 | 说明 |
|---|---|
| **数据域（domain）** | 一类业务聚合的稳定命名，如 `example-product`。由 `DomainKey<P>` 在共享契约模块中定义，生产端与消费端共用；域名只允许字母、数字、下划线、中划线，最长 32 位。 |
| **聚合（aggregate）** | 以业务主键 `aggregateId` 标识的一行数据；同一聚合的变更通过递增 `aggregateVersion` 表达先后。 |
| **快照（snapshot / payload）** | 某一时刻某一聚合的整行数据，类型为 `DomainKey<P>` 的 `P`。**必须与 ORM 实体分开**。删除事件（`op=DELETE`）的 payload 为空对象。 |
| **变更信封（MessageEnvelope）** | 跨服务线协议（v2），包含 `eventId`、`domain`、`tenantId`、`aggregateId`、`aggregateVersion`、`op`、`source`、`occurredAt`、`traceId`、`producer`、`payload`。 |
| **操作与来源** | `Operation`: `CREATE` / `UPDATE` / `DELETE` / `SNAPSHOT`；`ChangeSource`: `CHANGE`（业务变更）/ `REPUBLISH`（全量回填）。 |
| **投递模式（PayloadMode）** | `PAYLOAD`：事务内写完整快照进 outbox 与 Kafka；`ID`：事务内只登记主键，提交后由 relay 回调 `DataDomain.loadSnapshot` 回查完整快照再投递 Kafka。两种模式投递到 Kafka 的信封都是完整的。 |
| **outbox** | 生产库中的事务性事件表 `bus_outbox`，同时充当 relay 的任务队列。 |
| **镜像表（mirror）** | 消费端从 Kafka 快照幂等写入的本地只读副本，表结构由 `MirrorDefinition` 声明。 |
| **追平（caught up）** | 消费端本仓库特有的业务状态：首次接入或 `rebuild=true` 时从「未追平」开始，消费到启动时记录的末尾位点后变为已追平。 |

## 四种使用方式

| 场景 | 生产端 | 消费端 | 典型用途 |
|---|---|---|---|
| **数据同步（镜像下发）** | `ChangePublisher` / `ChangeRecorder` 写 outbox | 声明 `MirrorDefinition`，默认 `writer=jdbc` | 商品、租户、配置等主数据下发，供下游查询只读副本 |
| **普通通知回调** | 同上 | 开启数据域并注册 `ChangeHandler`，不声明 `MirrorDefinition` | 可接受重复的轻量通知；是否通知、幂等和补偿由业务负责 |
| **可靠通知** | 同上 | 引入 `notification-starter` 注册 `NotificationHandler` | 框架负责事务收件箱与通知意图；外部渠道由适配器发送，支持重试、租约和明确结果状态 |
| **先同步再通知** | 同上 | 同时声明 `MirrorDefinition` 与同域 `ChangeHandler`（`writer=jdbc`） | 下游既要维护镜像，又要据此通知用户或业务方；镜像写入成功后调用处理器 |

不同下游服务（各自独立的消费组）可以同时订阅同一个 topic，分别走数据同步或通知路径：

![多消费组订阅示意图](../public/diagrams/multi-consumer-groups.svg)

## 能力矩阵

| 能力 | 生产端 starter | 消费端 starter | 通知 starter |
|---|---|---|---|
| 事务内 outbox / 聚合版本 | ✅ | — | — |
| 分片投递、租约续期、退避重试、死信重放 | ✅ | — | — |
| 全量回填（定时 / 手动、速率、窗口、背压） | ✅ | — | — |
| 清理（逻辑删除保留窗口外数据） | ✅ | — | — |
| Kafka 订阅、批量解析、失败暂停与人工恢复 | — | ✅ | ✅（复用消费内核） |
| 镜像表幂等写入 / 自动建表补列 | — | ✅ | — |
| `ChangeHandler` 自定义处理 | — | ✅ | — |
| 事务收件箱（事件防重） | — | — | ✅ |
| 通知意图队列、发送租约、结果分类、人工处置 | — | — | ✅ |
| Micrometer 指标 / 健康检查 / 告警日志 | ✅ | ✅ | ✅（状态指标） |

## 设计边界（非目标）

- **不是开箱即用的通知中心**：不内置短信、邮件、App Push、站内信、IM 等渠道 SDK/适配器，也不负责订阅关系、收件人解析、模板渲染、频控与送达回执。它把业务变更可靠交给 `NotificationHandler` 接受或 `ChangeHandler` 回调，再通过接入方的渠道发送。
- **消息是业务变更快照**：生产端发布的是某个业务聚合的整行快照（删除事件为空对象），不是任意构造的通知文本。需要判断「变更前 → 变更后」时，应在业务侧保存旧状态，或把变化本身建模成独立事件行。
- **不承诺 exactly-once 的发送**：Kafka 投递是 at-least-once。可靠通知模块用同一本地事务提交业务结果、收件箱和通知意图，使已接受事件不再重复进入处理器；它不会把短信、推送等外部副作用变成恰好一次，渠道无幂等能力时结果不明不会自动重发。
- **全量回填与实时变更共用状态流**：`source=REPUBLISH`、`op=SNAPSHOT` 仅供数据同步补数。可靠通知默认在进入处理器前登记为已跳过；普通 `ChangeHandler` 仍需自行过滤。
- **SDK 不定义 HTTP 路径**：重发、死信查询与重放、通知人工处置均提供库 API，由接入服务按自身鉴权与租户归属规则暴露接口。
- **仅逻辑清理**：清理只置 `is_deleted=1`，不做物理删除；需要归档时由运维按保留期另行处理。

## 模块与依赖方向

```text
data-sync-bus/
├── data-sync-common/                             共享契约：信封、编码器、枚举、重发 DTO、公共常量/校验
├── data-sync-producer-spring-boot-starter/       生产端 Starter（自动装配）
├── data-sync-consumer-spring-boot-starter/       消费端 Starter（自动装配）
├── data-sync-notification-spring-boot-starter/   可选可靠通知 Starter（自动装配）
└── data-sync-example/                            生产者 / 消费者示例服务（不发布）
```

依赖方向单向：

![模块依赖方向图](../public/diagrams/module-dependencies.svg)

生产端与消费端互不依赖；可选通知模块只依赖消费端，不影响生产端。示例模块按角色分别依赖对应 starter，并复用不发布的 `data-sync-example-common`。

### 制品与坐标

| 制品 | 用途 | 版本 |
|---|---|---|
| `io.github.yuan686:data-sync-common` | 线协议与共享 DTO | 1.0.5 |
| `io.github.yuan686:data-sync-producer-spring-boot-starter` | 生产端 | 1.0.5 |
| `io.github.yuan686:data-sync-consumer-spring-boot-starter` | 消费端 | 1.0.5 |
| `io.github.yuan686:data-sync-notification-spring-boot-starter` | 可选可靠通知 | 1.0.5 |

两个核心 starter 都不包含数据库驱动与连接池，由接入工程自行提供（如 `mysql-connector-j`、`HikariCP` / `spring-boot-starter-jdbc`）。

## 技术栈与运行要求

| 项 | 要求 |
|---|---|
| JDK | 21 |
| Spring Boot | 3.5.x（父 POM `spring-boot-starter-parent:3.5.16`） |
| Maven | 3.9+ |
| 数据库 | MySQL 8（JSON 列、`ON DUPLICATE KEY UPDATE`、`NOW(3)`） |
| Kafka | 生产端使用 `kafka-clients` Producer；消费端使用 `kafka-clients` Consumer。只要 broker 与安全协议兼容即可 |
| Redis | 仅生产端在 `bus.enabled=true`（relay / 回填 / 清理 / 监控）时需要 Redisson；只写 outbox 模式可不连 Redis |
| 其它 | 消费端写镜像表只需要 JDBC 与数据源，不需要 Redis 与 MyBatis-Plus；可靠通知只需要 Kafka 与一个业务 `DataSource` |

## 下一步

- 建立全局视角：[架构概览](/guide/architecture)。
- 深入理解底层设计：[Transactional Outbox 与版本](/guide/outbox) → [Relay 投递机制](/guide/relay) → [全量回填](/guide/backfill) → [消费端幂等](/guide/consumer-internals) → [Inbox 与 Notification Intent](/guide/inbox)。
- 想立即运行示例：读[快速上手](/guide/quick-start)。
- 开始接入：按角色阅读[生产端 Starter](/guide/producer)、[消费端 Starter](/guide/consumer) 或[可靠通知 Starter](/guide/notification)。
