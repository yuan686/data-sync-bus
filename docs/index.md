---
layout: home
title: data-sync-bus
titleTemplate: 业务变更总线（Spring Boot Starter）
hero:
  name: data-sync-bus
  text: 业务变更总线
  tagline: 在业务事务内登记变更，由 Relay 可靠投递到 Kafka；下游幂等维护镜像数据，或用事务收件箱驱动可靠通知。
  image:
    src: /logo.svg
    alt: data-sync-bus
  actions:
    - theme: brand
      text: 快速上手
      link: /guide/quick-start
    - theme: alt
      text: 理解核心原理
      link: /guide/relay
    - theme: alt
      text: GitHub
      link: https://github.com/yuan686/data-sync-bus
features:
  - title: 事务内 Outbox
    details: 业务写表与事件登记在同一本地事务中，回滚不留消息；支持 PAYLOAD 与 ID 两种快照读取模式。
  - title: Relay 可靠投递
    details: 按聚合分片竞争 Redisson 锁，数据库行租约保护领取权；退避重试、死信与人工重放覆盖失败路径。
  - title: 幂等镜像同步
    details: 声明 MirrorDefinition 即可按 aggregate_version 条件 UPSERT，旧版本不会覆盖新数据。
  - title: 事务收件箱与通知意图
    details: Inbox 挡住重复入站，Notification Intent 将外部发送与 Kafka 消费解耦，明确区分已受理、失败与结果不明。
---

## 它是什么

`data-sync-bus` 是一组面向 Spring Boot 3 的**业务变更总线 Starter**：业务代码在同一个数据库事务里更新业务表并登记变更，事务提交后由后台 Relay 可靠投递到 Kafka；下游服务订阅后，既可以**同步数据**（幂等维护镜像表），也可以**发送消息通知**（事务收件箱 + 通知意图）。两条路径共用同一条可靠链路，区别只在消费端如何处理消息。

![一条业务事务驱动的完整链路](./public/diagrams/home-flow.svg)

图中箭头表示数据与控制流向：业务事务同时写入业务表与 `bus_outbox`，提交后唤醒 Relay；Relay 按分片领取事件并投递 Kafka；下游消费者各自按版本号或收件箱实现幂等处理。**点击任意原理图可放大、缩放与拖动查看。**

## 为什么做这个

直接在业务事务里发 Kafka 或调用下游，会遇到两类**无法靠重试消除**的双写问题：

- 业务事务回滚，但消息已经发出——下游收到从未生效的「幽灵事件」，已产生的外部通知副作用无法撤回；
- 业务事务提交成功，但消息发送失败——下游永久缺失这次变更，重试也找不到依据。

`data-sync-bus` 用 **Transactional Outbox + Relay** 拆开这两个动作：事务内只写数据库（业务表 + `bus_outbox` + `bus_aggregate_version`），提交后由后台 Relay 按分片领取并发送；失败走有界重试与死信，消费端用 `aggregate_version` 或 Inbox 保证幂等。

## 用了什么技术与为什么这么选

| 维度 | 选型 | 为什么 |
|---|---|---|
| 可靠投递 | Transactional Outbox + Relay | 事件随业务事务原子提交；发送失败、进程崩溃、多实例竞争都有明确的恢复路径 |
| 消息中间件 | Kafka（仅依赖 `kafka-clients`） | `aggregateId` 作分区 key 保证同聚合有序；消费组让多个下游独立订阅 |
| 多实例协调 | Redis + Redisson（仅生产端 Relay 需要） | 分片锁互斥 + 广播唤醒开箱即用；只写 Outbox 与消费端不碰 Redis |
| 数据库 | MySQL 5.7.8+（8.x 已回归验证） | 版本条件 UPSERT 依赖 `ON DUPLICATE KEY UPDATE` 等特性，方言边界明确不隐藏 |
| 交付形态 | 4 个 Spring Boot Starter + 1 个契约模块 | 事件登记必须与业务同库同事务，Starter 形态接入成本最低、按需引入 |

每项选型的完整对比分析见[项目总览 · 为什么按这个选型](/guide/overview#为什么按这个选型)。

## 最终达到什么目的

| 目标 | 结果 |
|---|---|
| **原子** | 业务提交 ⟺ 事件登记成功：回滚不留消息、提交不丢事件 |
| **可靠** | 至少一次投递：指数退避重试 → 死信 → 保留 `event_id` 人工重放 |
| **正确** | 同聚合版本有序 + 消费端幂等，等效 effectively-once processing |
| **好接** | 声明式接入 + 自动建表补列；指标 / 健康检查 / 告警开箱即用 |

## 三条接入路线

| 你的目标 | 需要的 Starter | 关键机制 |
|---|---|---|
| 把主数据可靠同步到下游只读副本 | 生产端 + 消费端 | `MirrorDefinition`、`aggregate_version` 条件 UPSERT |
| 业务变更后触发自定义处理 | 生产端 + 消费端 | `ChangeHandler`，自行保证幂等 |
| 需要事务去重、外部渠道重试与人工处置 | 生产端 + 可靠通知 | 事务 Inbox、Notification Intent、`NotificationSender` |

::: warning 语义边界
生产端投递语义是 **at-least-once**，消费端通过幂等写入实现 **effectively-once processing**，不承诺端到端 exactly-once；`Delivered` 仅表示外部渠道受理，不等于用户已收到或已读。详见[交付语义与设计边界](/guide/architecture#_5-交付语义与设计边界)。
:::

## 按角色选择阅读入口

| 你是… | 从这里开始 |
|---|---|
| 第一次了解项目 | [项目总览](/guide/overview) → [架构概览](/guide/architecture) |
| 想先跑通示例 | [快速上手](/guide/quick-start) |
| 要接入生产端 | [生产端 Starter](/guide/producer) → [Relay 投递机制](/guide/relay) |
| 要接入消费端 | [消费端 Starter](/guide/consumer) → [消费端幂等与恢复](/guide/consumer-internals) |
| 要做可靠通知 | [可靠通知 Starter](/guide/notification) → [Inbox 与 Notification Intent](/guide/inbox) |
| 要理解底层设计 | [Transactional Outbox 与版本](/guide/outbox) → [Relay 投递机制](/guide/relay) |
| 要扩展能力 | [扩展开发指南](/guide/extension) |
| 要上线与排障 | [部署与运维](/guide/operations) → [常见问题 FAQ](/guide/faq) |

## 模块一览

![Maven 模块依赖方向](./public/diagrams/module-dependencies.svg)

| 模块 | 职责 |
|---|---|
| `data-sync-common` | 线协议信封 `MessageEnvelope`（v2）、`EnvelopeCodec`、枚举与重发 DTO |
| `data-sync-producer-spring-boot-starter` | Outbox 写入、Relay 投递、死信重放、全量回填、逻辑清理与监控 |
| `data-sync-consumer-spring-boot-starter` | Kafka 消费、镜像表幂等写入、`ChangeHandler`、追平判断与指标 |
| `data-sync-notification-spring-boot-starter` | 可选可靠通知：事务 Inbox、通知意图、渠道 SPI 与发送执行器 |
| `data-sync-example` | 可独立运行的生产端与消费端示例（不发布到 Maven Central） |

生产端与消费端互不依赖；通知模块只依赖消费端内核。所有 Starter 当前版本为 `1.0.8`，基于 JDK 21、Spring Boot 3.5.x、MySQL 5.7.8+ 与 Kafka；Redis 仅在生产端开启 Relay 时必需。

[查看完整运行要求与版本坐标](/guide/overview#技术栈与运行要求) · [Apache License 2.0](https://github.com/yuan686/data-sync-bus/blob/master/LICENSE)
