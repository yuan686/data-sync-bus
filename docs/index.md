---
layout: home
title: data-sync-bus
titleTemplate: 业务变更总线（Spring Boot Starter）
hero:
  name: data-sync-bus
  text: 业务变更总线
  tagline: 业务事务内写 outbox，可靠投递到 Kafka；下游既可以幂等写镜像表同步数据，也可以事务收件箱驱动消息通知。
  image:
    src: /logo.svg
    alt: data-sync-bus
  actions:
    - theme: brand
      text: 快速上手
      link: /guide/quick-start
    - theme: alt
      text: 架构与原理
      link: /guide/architecture
    - theme: alt
      text: GitHub
      link: https://github.com/yuan686/data-sync-bus
features:
  - title: 事务内 outbox
    details: 业务写表与事件登记处于同一事务，回滚不留消息；PAYLOAD 写入完整快照，ID 模式只登记主键，提交后由 relay 回查。
  - title: 按聚合分片的有界 relay
    details: Redisson 分片锁竞争归属 + MySQL SKIP LOCKED 领取，aggregateId 作为 Kafka key；内置租约续期、指数退避与死信重放。
  - title: 幂等镜像写入
    details: 消费端只声明 MirrorDefinition，按 aggregate_version 条件 UPSERT；建表补列、位点提交、失败暂停与追平状态由 starter 负责。
  - title: 可靠通知可选模块
    details: 事务收件箱挡住重复入站，通知意图表负责外部发送调度与结果归属；渠道由 NotificationSender 适配器接入，不绑定具体 SDK。
  - title: 分块全量回填
    details: 按「租户 → 范围 → 主键」三级游标读取当前快照，支持定时/手动批次、速率控制、夜间窗口、背压与失败上限。
  - title: 可观测与可运维
    details: Micrometer 指标、健康检查、结构化告警日志；按域、数据源、topic 隔离，多实例通过数据库租约与分布式锁协作。
---

## 它解决什么问题

业务代码经常需要两件事：**把主数据变更可靠同步给下游服务**，以及**在业务变更后发出通知**。若直接在业务事务里发 MQ 或调用下游，会遇到「业务回滚消息已发」「业务提交消息丢失」「下游重复消费」「乱序覆盖新数据」「补数引发重复通知」等问题。

`data-sync-bus` 把这条链路封装成一组 Spring Boot Starter：

```text
业务事务                                        生产端 Starter                         消费端 Starter
┌─────────────────────┐              ┌───────────────────────────────┐   ┌────────────────────────────────┐
│ 写业务主表            │              │ relay：分片锁 + SKIP LOCKED 领取 │   │ 订阅 topic，批量拉取             │
│ ChangePublisher /    │──同一事务───▶│ 按聚合版本有序投递 Kafka         │──▶│ 解析信封 → Change                │
│ ChangeRecorder       │              │ 成功/退避重试/进入死信分类推进     │   │ 幂等写镜像表 / ChangeHandler /   │
│ 写 bus_outbox        │──提交后唤醒──▶│                               │   │ 可靠通知（收件箱 + 通知意图）      │
└─────────────────────┘              └───────────────────────────────┘   └────────────────────────────────┘
```

- **生产端**：业务写库与 outbox 同事务；提交后按聚合分片投递 Kafka，失败有界重试，不可重试或超限进入死信表，支持人工重放与全量回填。
- **消费端**：默认只声明 `MirrorDefinition`，由 starter 完成订阅、幂等写入、位点提交、建表补列与追平判断；也可以只注册 `ChangeHandler` 做自定义处理。
- **可靠通知（可选）**：`data-sync-notification-spring-boot-starter` 在业务库增加收件箱与通知意图表，把「事件防重」与「外部发送调度」从业务代码中剥离，渠道适配器由接入方实现。

## 选择你的接入路径

| 场景 | 消费端接入方式 | 典型用途 |
|---|---|---|
| **数据同步（镜像下发）** | 声明 `MirrorDefinition`，默认 `writer=jdbc`，按 `aggregate_version` 幂等写入镜像表 | 商品、租户、配置等主数据下发，供下游查询只读副本 |
| **普通通知回调** | 开启数据域并注册 `ChangeHandler`，不声明 `MirrorDefinition`，不写镜像表 | 可接受重复的轻量通知；是否通知、幂等和补偿由业务负责 |
| **可靠通知** | 引入 `notification-starter` 并注册 `NotificationHandler` | 框架负责事务收件箱与通知意图；外部渠道由适配器发送，支持重试、租约和明确的结果状态 |
| **先同步再通知** | 同时声明 `MirrorDefinition` 与同域 `ChangeHandler`（`writer=jdbc`） | 下游既要维护镜像，又要据此通知用户或业务方 |

> 本仓库是组件库 / Starter，不是开箱即用的通知中心：它不内置短信、邮件、站内信、IM、App Push 等渠道实现，也不负责订阅关系、收件人解析、模板渲染与频控；投递语义为 **at-least-once + 消费端幂等 = effectively-once**，不承诺端到端 exactly-once。

## 文档导航

| 你是… | 建议阅读 |
|---|---|
| 第一次了解项目 | [项目总览](/guide/overview) → [架构与设计原理](/guide/architecture) |
| 想先把示例跑起来 | [快速上手（运行示例）](/guide/quick-start) |
| 要接入生产端 | [生产端 Starter](/guide/producer) |
| 要接入消费端（数据同步） | [消费端 Starter](/guide/consumer) |
| 要做可靠消息通知 | [可靠通知 Starter](/guide/notification) |
| 要扩展或替换默认行为 | [扩展开发指南](/guide/extension) |
| 要上线、排障、做监控告警 | [部署与运维](/guide/operations) → [常见问题 FAQ](/guide/faq) |
| 要理解跨服务消息格式 | [公共契约与线协议](/guide/protocol) |

## 模块一览

```text
data-sync-bus/
├── data-sync-common/                             共享契约：MessageEnvelope（v2）、Operation、ChangeSource、PayloadMode、EnvelopeCodec、重发 DTO
├── data-sync-producer-spring-boot-starter/       生产端 Starter：事务内 outbox、relay 投递、死信重放、全量回填、清理、监控
├── data-sync-consumer-spring-boot-starter/       消费端 Starter：订阅、镜像表幂等写入、ChangeHandler、追平、建表补列、状态与指标
├── data-sync-notification-spring-boot-starter/   可选可靠通知模块：通知处理器、事务收件箱、通知意图、渠道适配器 SPI 与发送执行器
└── data-sync-example/                            可独立运行的生产者示例与消费者示例（不发布）
```

| 制品 | 用途 | 主要传递依赖 |
|---|---|---|
| `io.github.yuan686:data-sync-common` | 线协议与共享 DTO | jackson-databind、jackson-datatype-jsr310、swagger-annotations-jakarta、jakarta.validation-api |
| `io.github.yuan686:data-sync-producer-spring-boot-starter` | 生产端 | spring-boot-autoconfigure、spring-tx、mybatis-plus-core/annotation、mybatis-spring、redisson、kafka-clients、micrometer-core、spring-boot-actuator |
| `io.github.yuan686:data-sync-consumer-spring-boot-starter` | 消费端 | spring-boot-autoconfigure、spring-jdbc、kafka-clients、micrometer-core、spring-boot-actuator |
| `io.github.yuan686:data-sync-notification-spring-boot-starter` | 可选可靠通知 | consumer-starter 及公共契约 |

两个核心 starter 都不包含数据库驱动与连接池，由接入工程自行提供（如 `mysql-connector-j`、`spring-boot-starter-jdbc`）。

## 运行要求

| 项 | 要求 |
|---|---|
| JDK | 21（编译 `--release 21`） |
| Spring Boot | 3.5.x（父 POM 为 `spring-boot-starter-parent:3.5.16`） |
| Maven | 3.9+ |
| 数据库 | MySQL 8（`bus_outbox.payload_json` 使用 `json` 类型、领取依赖 `SKIP LOCKED`、写入依赖 `ON DUPLICATE KEY UPDATE`） |
| Kafka | 生产端依赖 `kafka-clients`；消费端依赖 Kafka 订阅 |
| Redis | 仅生产端开启 relay / 回填 / 清理时必需（Redisson 分片锁、广播唤醒）；只写 outbox 模式可不连 Redis |
| 其它 | 消费端使用 JDBC 写镜像表，不需要 Redis 与 MyBatis-Plus |

## 许可证

[Apache License 2.0](https://github.com/yuan686/data-sync-bus/blob/master/LICENSE)
