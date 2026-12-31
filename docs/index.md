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

## 它解决什么问题

业务系统常要同时完成「更新自己的数据库」与「让下游知道这件事」。直接在业务事务里发 Kafka 或调用下游，会遇到两类无法靠重试消除的双写问题：业务回滚但消息已发出，或业务提交成功但消息发送失败。

`data-sync-bus` 用 **Transactional Outbox + Relay** 拆开这两个动作，并把数据同步与消息通知统一到同一条变更链路上：

![一条业务事务驱动的完整链路](./public/diagrams/home-flow.svg)

图中箭头表示数据与控制流向：业务事务同时写入业务表与 `bus_outbox`，提交后唤醒 Relay；Relay 按分片领取事件并投递 Kafka；下游消费者各自按版本号或收件箱实现幂等处理。**点击任意原理图可放大、缩放与拖动查看。**

## 三条接入路线

| 你的目标 | 需要的 Starter | 关键机制 |
|---|---|---|
| 把主数据可靠同步到下游只读副本 | 生产端 + 消费端 | `MirrorDefinition`、`aggregate_version` 条件 UPSERT |
| 业务变更后触发自定义处理 | 生产端 + 消费端 | `ChangeHandler`，自行保证幂等 |
| 需要事务去重、外部渠道重试与人工处置 | 生产端 + 可靠通知 | 事务 Inbox、Notification Intent、`NotificationSender` |

::: warning 语义边界
生产端投递语义是 **at-least-once**，消费端通过幂等写入实现 **effectively-once processing**，不承诺端到端 exactly-once；`Delivered` 仅表示外部渠道受理，不等于用户已收到或已读。详见[交付语义与设计边界](/guide/architecture#5-交付语义与设计边界)。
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

生产端与消费端互不依赖；通知模块只依赖消费端内核。所有 Starter 当前版本为 `1.0.7`，基于 JDK 21、Spring Boot 3.5.x、MySQL 8 与 Kafka；Redis 仅在生产端开启 Relay 时必需。

[查看完整运行要求与版本坐标](/guide/overview#技术栈与运行要求) · [Apache License 2.0](https://github.com/yuan686/data-sync-bus/blob/master/LICENSE)
