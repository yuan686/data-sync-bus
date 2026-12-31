# 项目总览

## 这是什么

`data-sync-bus` 是一组面向 Spring Boot 3 的**业务变更总线 Starter**：业务代码在同一个数据库事务里更新业务表并登记变更，事务提交后由后台 Relay 可靠投递到 Kafka；下游服务订阅后，既可以**同步数据**（幂等维护镜像表），也可以**发送消息通知**（事务收件箱 + 通知意图）。两条路径共用同一条可靠链路，区别只在消费端如何处理消息。

一句话概括：**把「写自己的库」与「让下游知道」拆成「原子登记 + 异步可靠投递」两步，并把中间所有失败路径处理完。**

![一条业务事务驱动的完整链路](../public/diagrams/home-flow.svg)

图中箭头表示数据与控制流向：业务事务同时写入业务表与 `bus_outbox`，提交后唤醒 Relay；Relay 按分片领取事件并投递 Kafka；下游消费者各自按版本号或收件箱实现幂等处理。**点击原理图可放大、缩放与拖动查看。**

## 为什么做这个

业务系统经常要同时完成两件事：更新自己的数据库、让下游知道这次变更。直接在业务事务里发 Kafka 或调用下游，会遇到两类**无法靠重试消除**的双写问题：

| 失败场景 | 后果 |
|---|---|
| 业务事务回滚，但消息已经发出 | 下游收到从未生效的「幽灵事件」；已产生的外部通知副作用无法撤回 |
| 业务事务提交成功，但消息发送失败 | 下游永久缺失这次变更，重试也找不到依据 |

在没有这层封装时，业务服务要自己解决多实例乱序、重复投递、失败阻塞、补数协同等一连串问题。本项目的处理方式：

| 常见问题 | 本项目的处理方式 |
|---|---|
| 业务事务回滚，但 MQ 消息已经发出 | 变更登记在同一个本地事务内写入 `bus_outbox`，回滚时一起回滚 |
| 业务提交成功，但发送 MQ 失败导致丢消息 | 提交后由 relay 轮询领取 outbox 并投递，失败按退避重试 |
| 多实例并发投递同一聚合，导致乱序覆盖 | `aggregateId` 作为 Kafka key；同聚合版本严格递增且只允许队头先发 |
| 消息重复投递，下游镜像表被旧数据覆盖 | 消费端按 `aggregate_version` 条件写入，旧版本自动跳过，无需 inbox 表 |
| 补数据与实时变更互相覆盖 | 共用同一套版本流；跨实例最终正确性由 `bus_aggregate_version` 行锁与消费端版本条件写入兜底，`RealtimeOverrideTracker` 仅用于本进程减载 |
| 失败消息阻塞整个分区且无人知晓 | 有界重试后转死信表并告警；消费端耗尽后暂停分区并保留位点，可人工恢复 |
| 通知发送需要本地防重与渠道重试 | 可选可靠通知模块提供事务收件箱、通知意图状态机、租约与人工处置入口 |

## 用了什么技术

| 层 | 技术 | 在项目中的角色 |
|---|---|---|
| 运行时 | Java 21（LTS） | 所有模块的编译与运行目标 |
| 应用框架 | Spring Boot 3.5.x | Starter 自动装配（`AutoConfiguration.imports`）、事务同步、健康检查 |
| 数据访问 | MyBatis + MyBatis-Plus（生产端）；纯 JDBC（消费端） | Outbox / Relay / 死信 / 回填的 SQL 映射；镜像写入 `JdbcChangeWriter` 不依赖 MyBatis |
| 消息中间件 | Apache Kafka（仅依赖 `kafka-clients`） | 变更事件总线；`key = aggregateId` 保证同聚合分区内有序 |
| 协调服务 | Redis + Redisson | Relay 分片锁互斥、`RTopic` 广播唤醒；仅生产端开启 Relay 时需要 |
| 数据库 | MySQL 5.7.8+（8.x 已回归验证） | 业务表与 `bus_outbox`、`bus_aggregate_version` 等 4 张总线表同库同事务 |
| 可观测 | Micrometer + Actuator HealthIndicator | `data-sync.*` 指标、健康检查、结构化告警日志 |
| 构建 | Maven 3.9+ / Lombok | 多模块聚合构建，制品发布到 Maven Central |
| 文档 | VitePress + SVG 原理图 | 本文档站点 |

## 为什么按这个选型

![技术选型决策链：从双写问题到交付形态](../public/diagrams/tech-selection.svg)

### 为什么是「Transactional Outbox + Relay」

| 方案 | 能否消除双写不一致 | 主要代价 |
|---|---|---|
| 业务事务内直接发 Kafka | 不能 | 回滚时撤不回消息；提交后发送失败即丢 |
| 事务提交后内存异步发送 | 不能 | 进程崩溃即丢，没有可恢复的状态 |
| CDC / Binlog 订阅（Debezium 等） | 能捕获行变更 | 额外基础设施与 binlog 权限；表达不了「业务事件」与自定义 `aggregate_version`，回填协同复杂 |
| **事务内 Outbox + 事务外 Relay（本项目）** | 能：事件随业务事务原子提交 | 多一张表与至少一次投递，消费端必须幂等 |

Outbox 把「发送是否成功」这个不确定性收敛到一个可恢复的数据库状态（`bus_outbox` 的 `status` / `attempts` / `claim_token`），发送失败、进程崩溃、多实例竞争都有明确的重试与恢复路径。

### 为什么选 Kafka

`aggregateId` 作分区 key 天然保证同聚合顺序；消费组模型让多个下游服务**各自独立订阅**同一 topic（互不抢数据、互不影响位点）；生态成熟。本项目只依赖 `kafka-clients`，不绑定任何 broker 定制功能。

### 为什么用 Redis + Redisson（且只给生产端）

Relay 多实例协作需要两件事：**互斥**（同一分片同一时刻只有一个实例处理）与**唤醒**（提交后立即投递而不是干等轮询）。Redisson 的 `RLock` 与 `RTopic` 开箱即用，避免自研协调代码；同时把它限定为**仅生产端 `bus.enabled=true` 时必需**——只写 Outbox 的进程和消费端完全不碰 Redis。

### 为什么只支持 MySQL

总线的 SQL 大量使用 `ON DUPLICATE KEY UPDATE`（版本条件 UPSERT）、`NOW(3)`、`JSON` 列与 `information_schema`（均为 MySQL 5.7 支持项）。与其做一个收益有限的跨库抽象层，不如把方言依赖明确写进边界（见下文「设计边界」），接入前就知道适不适配。

### 为什么做成 Spring Boot Starter

总线不是独立服务，而是**嵌进业务进程的能力**：事件登记必须与业务表同库同事务，拆成独立部署反而制造新的一致性问题。Starter 形态让接入方「加依赖 + 写少量声明」即可，自动装配负责建表、线程、Kafka 客户端与监控；生产端与消费端互不依赖，可按角色单独引入。

### 为什么幂等放在消费端

数据库与 Kafka 无法原子提交，「至少一次投递」不可避免。与其追求端到端 exactly-once（需要事务性生产者、事务性消费者与幂等 broker，且仍覆盖不了外部渠道副作用），不如把重复收敛到消费端单点：镜像场景用 `aggregate_version` 条件 UPSERT，通知场景用事务 Inbox 唯一键去重——重复数据被挡在业务副作用之前。

## 最终达到什么目的

| 目标 | 落点 |
|---|---|
| 原子性 | 业务表、`bus_aggregate_version`、`bus_outbox` 同库同事务提交：回滚不留消息、提交不丢事件 |
| 可靠投递 | Relay 至少一次投递：指数退避重试、不可重试与超限进死信、保留原 `event_id` 支持人工重放 |
| 顺序正确 | 同聚合版本严格递增、队头约束发送；`aggregateId` 作 Kafka key 保证分区内有序 |
| 幂等消费 | 版本条件 UPSERT / Inbox 唯一键：重复与乱序不产生错误副作用，等效 effectively-once |
| 低成本接入 | 声明 `DomainKey` / `MirrorDefinition` / `NotificationHandler` 即可；自动建表补列、自动装配 |
| 可运维 | Micrometer 指标、健康检查、告警日志、手动回填、死信重放、分区暂停与恢复 |
| 可扩展 | 渠道适配器 Spring Bean + SPI 双注册、拦截器责任链、自定义写库与发号器（见[扩展开发](/guide/extension)） |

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
| `io.github.yuan686:data-sync-common` | 线协议与共享 DTO | 1.0.8 |
| `io.github.yuan686:data-sync-producer-spring-boot-starter` | 生产端 | 1.0.8 |
| `io.github.yuan686:data-sync-consumer-spring-boot-starter` | 消费端 | 1.0.8 |
| `io.github.yuan686:data-sync-notification-spring-boot-starter` | 可选可靠通知 | 1.0.8 |

两个核心 starter 都不包含数据库驱动与连接池，由接入工程自行提供（如 `mysql-connector-j`、`HikariCP` / `spring-boot-starter-jdbc`）。

## 技术栈与运行要求

| 项 | 要求 |
|---|---|
| JDK | 21 |
| Spring Boot | 3.5.x（父 POM `spring-boot-starter-parent:3.5.16`） |
| Maven | 3.9+ |
| 数据库 | MySQL 5.7.8+（JSON 列、`ON DUPLICATE KEY UPDATE`、`NOW(3)`；8.x 已回归验证） |
| Kafka | 生产端使用 `kafka-clients` Producer；消费端使用 `kafka-clients` Consumer。只要 broker 与安全协议兼容即可 |
| Redis | 仅生产端在 `bus.enabled=true`（relay / 回填 / 清理 / 监控）时需要 Redisson；只写 outbox 模式可不连 Redis |
| 其它 | 消费端写镜像表只需要 JDBC 与数据源，不需要 Redis 与 MyBatis-Plus；可靠通知只需要 Kafka 与一个业务 `DataSource` |

## 下一步

- 建立全局视角：[架构概览](/guide/architecture)。
- 深入理解底层设计：[Transactional Outbox 与版本](/guide/outbox) → [Relay 投递机制](/guide/relay) → [全量回填](/guide/backfill) → [消费端幂等](/guide/consumer-internals) → [Inbox 与 Notification Intent](/guide/inbox)。
- 想立即运行示例：读[快速上手](/guide/quick-start)。
- 开始接入：按角色阅读[生产端 Starter](/guide/producer)、[消费端 Starter](/guide/consumer) 或[可靠通知 Starter](/guide/notification)。
