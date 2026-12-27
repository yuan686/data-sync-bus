# 可靠通知模块

这是 `data-sync-bus` 的**可选消费端模块**，用来把业务变更变成站内通知、短信、邮件或推送。它不提供联系人、模板、频控、渠道路由和已读回执，只负责容易写错的部分：事务一致性、进程内与多实例防重、渠道发送排队、重试、租约和结果归属。

## 按需要建表

| 接入方式 | 框架表 | 接入方要写的业务代码 |
|---|---|---|
| 站内信、待办等，直接写自己的通知表 | 收件箱 `bus_notification_inbox` | 写通知表；失败抛异常 |
| 短信、邮件、推送等外部发送 | 收件箱和 `bus_notification_intent` | 判断是否通知、收件人和内容；实现渠道适配器 |
| 普通 `ChangeHandler` 回调 | 无 | 自己处理重复和补偿 |

只做数据同步的消费端不引入本模块，也不建任何新表。只做站内通知时不会创建通知意图表。表由框架管理，业务代码不直接写，也不需要再实现 `eventId` 去重表。

## 站内通知

```java
@Bean
NotificationHandler<ExampleProduct> productNotice(JdbcTemplate jdbc) {
    return NotificationHandler.of(
            NotificationSubscription.of("product-notice", ExampleProduct.PRODUCT),
            (change, actions) -> {
                if (change.getOp() != Operation.CREATE) {
                    return;
                }
                jdbc.update("INSERT INTO app_notice (event_id, title) VALUES (?, ?)",
                        change.getEventId(), change.getPayload().getName());
            });
}
```

`NotificationHandler` 的签名是 `(Change<P>, NotificationActions)`。框架用自身的 `TransactionTemplate` 开启事务，先占用收件箱，再调用处理器，提交成功后才推进 Kafka 位点；处理器抛异常时，业务写入和收件箱一起回滚。处理器应使用和模块相同 `DataSource` 的数据库访问组件，这样业务写入会加入框架事务。

处理器可能因事务失败而再次进入，但已提交的事件不会再次调用。重复投递、位点提交失败和重启都由收件箱挡住。不要在这个事务里调用远程渠道；这会把外部副作用带进一个无法回滚的数据库事务。

## 外部通知

### 1. 决定并登记动作

```java
@Bean
NotificationHandler<ExampleProduct> productSms(SmsTemplate templates) {
    return NotificationHandler.of(
            NotificationSubscription.of("product-sms", ExampleProduct.PRODUCT),
            (change, actions) -> {
                if (change.getOp() != Operation.CREATE) {
                    return;
                }
                // 返回值是稳定的意图 ID；需要人工处置时，应和业务记录在同一事务内保存。
                String intentId = actions.enqueue(new NotificationAction(
                        "owner-sms", "sms", "recipient:" + change.getPayload().getOwnerId(),
                        templates.productCreated(change.getPayload())));
            });
}
```

一个事件可以登记多个动作，`key` 在同一事件内唯一，大小写敏感。`orderingKey` 为空表示独立发送；指定时，同一订阅、渠道和排序键按已提交意图的数据库 ID 串行执行。框架只保证领取后不并发越过和失败阻塞，不会重排上游事件：同键事件若分布在不同 Kafka 分区或由多实例并发处理，入站顺序仍可能不同，不能替代业务层的事件定序。前序动作失败或结果不明时后序会被挡住，直到人工确认或取消这些前序动作。不同键互不阻塞。

### 2. 注册渠道适配器

```java
@Bean
NotificationSender smsSender(SmsClient client) {
    return new NotificationSender() {
        @Override
        public String channel() {
            return "sms";
        }

        @Override
        public boolean supportsIdempotentRetry() {
            return client.acceptsIdempotencyKey();
        }

        @Override
        public DeliveryResult send(NotificationTask task) {
            SmsContent content = SmsContent.fromJson(task.payloadJson());
            try {
                String receipt = client.send(task.intentId(), content);
                return DeliveryResult.delivered(receipt);
            } catch (RejectedBeforeSend e) {
                return DeliveryResult.retryable(e.getMessage());
            } catch (InvalidContent e) {
                return DeliveryResult.permanent(e.getMessage());
            } catch (RuntimeException e) {
                return DeliveryResult.unknown("渠道响应不明：" + e.getMessage());
            }
        }
    };
}
```

渠道名非空且最多 64 个字符，支持 Unicode，但应在升级中保持稳定。`task.intentId()` 在重试中保持不变，是传给渠道的幂等键。适配器必须按渠道真实语义把结果分类：

- 明确成功：`delivered(receipt)`，只表示渠道已受理，不表示用户已送达或已读。
- 明确未发送且可重试：`retryable(reason)`。
- 确定性业务拒绝：`permanent(reason)`。
- 超时、响应丢失或结果无法判断：`unknown(reason)`。框架只有在该适配器声明 `supportsIdempotentRetry=true` 时才重发；否则保留为 `UNKNOWN`，不能自动判断是重发还是不重发。

适配器抛出异常会被框架按结果不明处理。不要为了“让它重试”而抛出含义不明的异常；只有确定渠道尚未受理时才返回可重试失败。服务商幂等键可能有有效期，适配器还需保证该有效期内重试是安全的。

### 3. 配置与生命周期

```yaml
data-sync:
  notification:
    data-source: businessDataSource   # 有多个数据源时显式指定，默认要求唯一
    bootstrap-servers: 127.0.0.1:9092 # 未配置时沿用 data-sync.consumer.bootstrap-servers
    schema-update: false              # 生产由版本化脚本管理
    max-attempts: 8                   # 事件入站事务失败后的尝试次数，耗尽暂停分区
    include-backfill: false           # 全量回填只登记、不进入处理器
    subscriptions:
      product-notice:
        enabled: true
        # topic: bus.v1.example-product
        # group-id: demo.notification.product-notice
        auto-offset-reset: latest
    dispatch:
      enabled: true
      threads: 2
      lease: 2m                       # 必须大于渠道调用超时
      max-attempts: 8
      retry-base-delay: 3s
      retry-max-delay: 5m
```

- 订阅名是稳定身份，写入收件箱；不要通过改名让同一事件重新生效。默认消费组为 `{spring.application.name}.notification.{订阅名}`，与镜像同步组隔离。
- 新订阅默认从 `latest` 开始，避免首次上线补发历史。生产环境仍应显式配置起点；已提交位点优先。
- 启动只需 Kafka、一个业务 DataSource 和已注册的处理器。没有 `NotificationSender` 时不启动外发线程，也不创建通知意图表。
- 通知消费者继承 `data-sync.consumer.kafka-properties` 及同业务域的 `data-sync.consumer.domains.{domain}.kafka-properties`，便于统一使用 SASL/SSL。每个通知订阅仍必须使用独立消费组；已启用的订阅若配置成相同地址、topic 和 group-id，会在启动时报错。
- 发送使用数据库租约，不依赖 Redis。多实例可以同时启动；发件线程数与 `dispatch.threads` 对应。租约应大于一次渠道调用的最长耗时。
- 入站事务重试耗尽后由 `NotificationRuntime.consumerStatuses()` 查看各订阅状态，通过 `resumeConsumer(订阅名)` 恢复；同时注册 `data-sync.notification.{订阅名}.*` 的 lag、失败、追平与暂停指标。该恢复入口与镜像同步的 `DataSyncConsumers` 相互独立。
- `schema-update=true` 只建缺失表。生产建议设为 `false`，由 DBA 在应用启动前执行 `META-INF/data-sync-notification/001-inbox.sql`，有外部发送时再执行 `002-intent.sql`。

## 状态和人工处置

收件箱不默认过期。它的保留范围必须覆盖允许的重放范围，包括 Kafka 保留期、人工重置位点和灾备恢复；删除收件箱记录或重置到保留范围外，会使同一事件再次进入处理器。

通知意图状态包括 `PENDING`、`SENDING`、`RETRY_WAIT`、`SENT`、`FAILED`、`UNKNOWN`、`CANCELLED`、`RESOLVED`。`NotificationRuntime.notifications()` 提供 `status(intentId)`、`resolve(intentId)` 和 `cancel(intentId)`，意图 ID 来自 `actions.enqueue(...)` 的返回值。应用应把它挂在自己的鉴权、租户校验和审计接口后：

- `cancel` 只取消未发送或已失败的意图，不发消息；取消后同一排序键的后续动作可以继续。
- `resolve` 用于人工确认失败或结果不明的意图已经处理，释放同一排序键。它不发送，也不会反推此前是否已送达。
- 要让用户再收到一条通知，应生成新的动作/意图，而不是重置旧意图。旧意图的幂等键和成功记录是审计边界。
- 幂等渠道在结果不明状态下耗尽重试次数仍保留 `UNKNOWN`，不会降级为 `FAILED`；租约过期且预算耗尽同样处理。调低 `dispatch.max-attempts` 后，历史 `RETRY_WAIT` 若已达新上限会在下次调度时收敛，幂等渠道按 `UNKNOWN`、其余按 `FAILED` 处理。
- 通知意图表保存发送 payload、结果摘要和回执，属于业务数据，不是日志。框架不做自动清理，也不会脱敏；接入方必须按数据最小化原则决定 payload 内容，设置审计访问、保留期和删除作业，并避免把渠道密钥写入 payload 或适配器错误信息。

## 与旧 `ChangeHandler` 的区别

直接 `ChangeHandler` 仍在核心消费端，适合可幂等重算或可接受重复的回调。它没有本地收件箱和外部意图表：外部发送失败占住分区，整批重试可能再次调用成功的处理器，失败耗尽后会暂停但不会替业务补发。可靠通知请迁移到本模块，并停用旧消费组的通知逻辑，避免两个组各发一次。

本模块当前从现有业务变更 topic 和 `Change<P>` 读取事件。全量回填默认在进入处理器前登记为已跳过，不产生通知。任意业务事件的轻量发布接口仍是独立能力，不应把整行快照或伪造的数据行当作通用事件总线。
