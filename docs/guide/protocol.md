# 公共契约与线协议

`data-sync-common` 是生产端与消费端共享的稳定契约模块。它只包含线协议、枚举、DTO 与无状态工具，不依赖 Spring 容器，也不包含数据库或 Kafka 运行时。

## 1. 数据域标识 `DomainKey`

```java
public record DomainKey<P>(String name, Class<P> payloadType) {
    public static <P> DomainKey<P> of(String name, Class<P> payloadType);
    public static String defaultTopic(String domain); // bus.v1.{domain}
}
```

约束与约定：

- 域名正则 `[A-Za-z0-9_-]{1,32}`，须与 `bus.domain` / `bus.domains` 以及消费端 `data-sync.consumer.domains.<domain>` 完全一致。
- `payloadType` 是整行快照类型 `P`，**不是 ORM 实体**；生产端与消费端必须使用同一个类（相同的字段名与 JSON 形状）。通常放在业务共享模块中定义一次。
- 域名的合法性在构造 `DomainKey` 时校验；`SyncProperties` 解析配置、`DomainGuard` 启动校验时也会复用同一校验。

## 2. 线协议版本

- Kafka 信封固定为 **v2**（`MessageEnvelope.SCHEMA_VERSION = 2`），PAYLOAD 与 ID 模式投递到 Kafka 的信封完全一致。
- `schema_version` 在 outbox 行上的取值用于区分该行是否需要回查：
  - `2`：PAYLOAD 行，`payload_json` 是完整快照；
  - `3`（`MessageEnvelope.SCHEMA_VERSION_ID`）：ID 模式行，`payload_json` 为 `{}`，relay 投递前回查后组装信封；**Kafka 信封仍为 2**。
- 消费端默认 `payload-mode=PAYLOAD`，会拒绝 `schemaVersion >= 3` 的消息；消费端 `payload-mode=ID` 只接受 `schemaVersion=3` 并需要 `SnapshotLoader`。当前生产端 starter 不会向 Kafka 投递 `schemaVersion=3`，接入时消费端保持默认即可。

## 3. 信封字段（v2）

`com.datasync.common.envelope.MessageEnvelope<P>`：

| 字段 | 类型 | 说明 |
|---|---|---|
| `eventId` | `String` | 事件稳定身份，取事务内生成的 outbox 主键（雪花 ID 字符串）；死信重放保持不变；全量回填每次生成新值。数据同步**不**按它去重 |
| `domain` | `String` | 数据域 |
| `schemaVersion` | `Integer` | Kafka 信封固定为 `2` |
| `tenantId` | `Long` | 租户 ID |
| `aggregateId` | `String` | 聚合主键字符串，同时是 Kafka 消息 key |
| `aggregateVersion` | `long` | 该聚合的事务内递增版本，同聚合有序与消费端幂等/乱序保护使用 |
| `op` | `Operation` | `CREATE` / `UPDATE` / `DELETE` / `SNAPSHOT` |
| `source` | `ChangeSource` | `CHANGE`（业务变更）/ `REPUBLISH`（全量回填） |
| `occurredAt` | `OffsetDateTime` | 事件写入事务时的时间，近似业务事务提交时间 |
| `traceId` | `String` | 从业务线程 MDC 的 `traceId` 捕获；relay 不重新取值 |
| `producer` | `String` | 生产者服务名（配置 `bus.producer` 或 `spring.application.name`，缺失为 `unknown`） |
| `payload` | `P` | 完整业务快照；`DELETE` 为空对象 `{}` |

`aggregateIdValue()` 可将 `aggregateId` 解析为 `Long`，解析失败抛 `NumberFormatException`。

### 示例消息

```json
{
  "eventId": "1861619329629310976",
  "domain": "example-product",
  "schemaVersion": 2,
  "tenantId": 1,
  "aggregateId": "1001",
  "aggregateVersion": 3,
  "op": "UPDATE",
  "source": "CHANGE",
  "occurredAt": "2026-12-28T15:20:31.123+08:00",
  "traceId": "7f0d8e3a1f6b4c2d",
  "producer": "example-producer",
  "payload": {
    "id": 1001,
    "tenantId": 1,
    "name": "无线鼠标静音版",
    "price": 99.00,
    "counter": 1,
    "changedAt": "2026-12-28T15:20:31",
    "isDeleted": 0
  }
}
```

ID 模式的变化只发生在 outbox 行：事务内 `payload_json={}`、`schema_version=3`；relay 回查后投递到 Kafka 的信封与上例相同（`schemaVersion=2`，`payload` 为完整快照）。

## 4. 枚举与语义

### 4.1 `Operation`

| 值 | 语义 |
|---|---|
| `CREATE` | 新增 |
| `UPDATE` | 修改；**业务逻辑删除也使用 UPDATE**，由快照的删除标记位表达 |
| `DELETE` | 明确删除事件；消息 payload 为空对象 `{}` |
| `SNAPSHOT` | 分块全量回填的快照行（配合 `source=REPUBLISH`），消费端按整行 UPSERT 处理 |

线协议使用大写枚举名。反序列化大小写不敏感（`EnumValues.parse`），空值反序列化为 `null`。

### 4.2 `ChangeSource`

| 值 | 语义 |
|---|---|
| `CHANGE` | 业务实时变更 |
| `REPUBLISH` | 全量重发（回填补数） |

两种来源在下游写入逻辑上一致；`source` 与 `op` 用于监控、排查，以及通知处理器的过滤（`REPUBLISH` / `SNAPSHOT` 默认不进入可靠通知处理器）。

### 4.3 `PayloadMode`

| 值 | 事务内行为 | outbox `payload_json` / `schema_version` | Kafka 信封 |
|---|---|---|---|
| `PAYLOAD`（默认） | 锁版本后读取最终快照并写入 outbox | 完整快照 / `2` | 完整快照，`schemaVersion=2` |
| `ID` | 只登记主键占位，不读完整快照 | `{}` / `3` | relay 回查后为完整快照，`schemaVersion=2` |

`PayloadMode.parse(value)` 空值视为 `PAYLOAD`，非法值抛 `IllegalStateException`。`requireCompatible(schemaVersion)` 实现消费端版本匹配校验。

## 5. 编解码器 `EnvelopeCodec`

`EnvelopeCodec` 使用独立的 Jackson 配置，**不注入业务应用的 `ObjectMapper`**，避免应用侧配置（如 Long 转 String、日期格式、自定义序列化器）污染跨服务线协议：

```java
ObjectMapper MAPPER = JsonMapper.builder()
        .addModule(new JavaTimeModule())
        .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
        .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
        .disable(DeserializationFeature.ADJUST_DATES_TO_CONTEXT_TIME_ZONE)
        .build();
```

特点：

- 日期输出 ISO-8601 字符串（`occurredAt` 带偏移量）；
- 反序列化忽略未知字段，因此 v2 消费者可读取在途 v1 消息里的旧字段 `seq`、`rowHash`（忽略并按存量消息消费完）；
- 方法：`write(MessageEnvelope)`、`read(json, payloadType)`、`writePayload(Object)`、`readPayload(json, payloadType)`、`readPayload(json, TypeReference)`、`readEmptyPayload(payloadType)`；
- 所有编解码异常统一包装为 `IllegalArgumentException`。

## 6. Topic、Key 与命名

| 项 | 规则 |
|---|---|
| 默认 topic | `bus.v1.{domain}`（`DomainKey.defaultTopic`），PAYLOAD 与 ID 模式相同 |
| 消息 key | `aggregateId` 字符串；同聚合进入同一分区，是「按聚合有序」的基础 |
| 生产端覆盖 topic | 仅单域通过 `bus.kafka.topic` 生效；多域一律按域名推导 |
| 消费端覆盖 topic | `data-sync.consumer.domains.{domain}.topic`（以及通知订阅的 `data-sync.notification.subscriptions.{订阅名}.topic`） |
| 两端一致性 | 自定义 topic 时生产端与消费端必须配置相同名称；消费端还会校验信封 `domain` 与订阅域一致 |
| 建议 topic 配置 | `cleanup.policy=compact`、`segment.ms=1d`、`min.compaction.lag.ms=1d`；是否压缩按消费方重放策略评估 |

## 7. 信封兼容性约束

- v2 字段名与 JSON 格式固定；**新增字段只能追加**，消费端忽略未知字段。不兼容变更需升级 `SCHEMA_VERSION` 并人工确认。
- 升级线协议版本时，**先升级消费端（兼容旧消息）再升级生产端**。
- 变更数据域时，生产端与消费端需同时确认 `DomainKey` 名称、快照类型与 topic 一致。
- 业务侧新增或修改快照字段时，消费端快照类型同步更新；镜像表新列必须允许 NULL（删除消息可能先落下只含主键与删除标记的行），可由 `MirrorDefinition` 的 `schema-update` 自动补列。
- 快照字段不建议使用 `Long` 依赖应用侧「转字符串」配置：线协议使用默认 Jackson 序列化，消费端类型必须与之匹配（如 `Long` 用 `long`/`Long`）。

## 8. 重发 DTO

`com.datasync.common.republish` 只提供 DTO，不含 HTTP 路径、鉴权与租户归属校验，由接入业务服务负责：

| 类型 | 字段 |
|---|---|
| `RepublishRequest` | `scopeIds`（范围主键，最多 500 个，空表示全部范围；租户级数据域不支持非空范围）、`nightOnly`（是否仅夜间窗口执行，`null` 视为 true）、`domain` |
| `RepublishQuery` | `batchId`（必填）、`domain` |
| `RepublishBatchView` | `batchId`、`domain`、`triggerType`（`MANUAL` / `SCHEDULED`）、`scopeIds`、`nightOnly`、`status`（`WAITING` / `RUNNING` / `PAUSED` / `DONE` / `FAILED`）、`totalCount`（估算值）、`writtenCount`、`lastError`、`startedTime`、`finishedTime`、`createdTime` |

`tenantId` 不在 DTO 中传递：接入服务必须从登录上下文取得租户后再调用 `RepublishService`。

## 9. 公共支撑工具

`com.datasync.common.support` 提供跨模块共用常量和纯函数工具：

| 类型 | 内容 |
|---|---|
| `BusConstants` | `CHUNK_SIZE=500`、`MAX_SCOPE_IDS=500`、`MAX_BATCH_SIZE=1000`、`MAX_CONCURRENCY=64`、`MAX_ATTEMPTS=100`、`DEFAULT_MAX_ATTEMPTS=8`、`MAX_NAME_LENGTH=128`、`MAX_ERROR_LENGTH=500`、`EMPTY_OBJECT_JSON="{}"`、`TRACE_ID_KEY="traceId"`、删除标记 `0/1` |
| `Batches` | 分批、去重排序（生产端主键锁序与版本批处理） |
| `Backoffs` | 指数退避计算（生产端 relay 与通知发送共用） |
| `Texts` / `SqlTexts` | UTF-8 字节长度、错误摘要截断、SQL 标识符校验与反引号转义、读取 classpath 文本、提取 `CREATE TABLE` 定义 |
| `Validations` / `EnumValues` | 非空与文本校验、枚举值解析 |
