package com.datasync.consumer.change;

import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.envelope.Operation;
import com.datasync.common.support.BusConstants;
import com.datasync.common.support.Validations;

import java.time.OffsetDateTime;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * 一条变更，即一条总线消息解析后的整行快照。字段全部 final，构造后不可改写。
 *
 * <p>消费端幂等与乱序保护使用 {@link #aggregateVersion}：只有消息版本不小于镜像表已存版本时才覆盖。
 * {@link #eventId} 是事件稳定身份，用于日志与排查，不作为写入去重键。
 * 读取缺少版本的旧消息时 {@code aggregateVersion=0}。</p>
 *
 * @param <P> 整行内容
 *
 * @author yuan686
 */
public class Change<P> {

    private static final int MAX_EVENT_ID_LENGTH = 128;

    private final String eventId;
    private final Long id;
    private final Long tenantId;
    private final long aggregateVersion;
    private final Operation op;
    private final ChangeSource source;
    private final OffsetDateTime occurredAt;
    private final P payload;
    private final boolean deleted;
    private final boolean removed;
    /** 来源 topic；直接构造（如单测）时为 {@code null}。 */
    private final String topic;
    /** 来源 Kafka 分区号；未知为 -1。 */
    private final int partition;
    /** 来源 Kafka 位点；未知为 -1。 */
    private final long offset;
    /** 生产端从 MDC 捕获的链路 ID；旧消息可能为 {@code null}。 */
    private final String traceId;
    /** 信封线协议版本；旧消息可能为 {@code null}。 */
    private final Integer schemaVersion;

    protected Change(Change<P> other) {
        this(other.eventId, other.id, other.tenantId, other.aggregateVersion, other.op, other.source,
                other.occurredAt, other.payload, other.deleted, other.removed,
                other.topic, other.partition, other.offset, other.traceId, other.schemaVersion);
    }

    private Change(String eventId, Long id, Long tenantId, long aggregateVersion, Operation op, ChangeSource source,
                   OffsetDateTime occurredAt, P payload, boolean deleted, boolean removed,
                   String topic, int partition, long offset, String traceId, Integer schemaVersion) {
        this.eventId = eventId;
        this.id = id;
        this.tenantId = tenantId;
        this.aggregateVersion = aggregateVersion;
        this.op = op;
        this.source = source;
        this.occurredAt = occurredAt;
        this.payload = payload;
        this.deleted = deleted;
        this.removed = removed;
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.traceId = traceId;
        this.schemaVersion = schemaVersion;
    }

    /**
     * 由消息信封构造。缺 {@code eventId}/{@code aggregateId}/{@code tenantId}/{@code op} 视为毒消息。
     *
     * @param message      已解析信封
     * @param emptyPayload DELETE 且 payload 为空时用于占位的空对象工厂
     * @param deletedFlag  从快照读取逻辑删除标记
     * @param <P>          整行内容
     * @return 不可变变更
     * @throws IllegalArgumentException 必填字段缺失
     */
    public static <P> Change<P> of(MessageEnvelope<P> message, Supplier<P> emptyPayload,
                                   Function<P, Integer> deletedFlag) {
        Validations.notNull(message.getEventId(), "消息字段 eventId 不能为空，请检查消息内容");
        if (message.getEventId().isBlank() || message.getEventId().length() > MAX_EVENT_ID_LENGTH) {
            throw new IllegalArgumentException("消息字段 eventId 不能为空白且长度不能超过 " + MAX_EVENT_ID_LENGTH);
        }
        Validations.notNull(message.getAggregateId(), "消息字段 aggregateId 不能为空，请检查消息内容");
        Validations.notNull(message.getTenantId(), "消息字段 tenantId 不能为空，请检查消息内容");
        Validations.notNull(message.getOp(), "消息字段 op 不能为空，请检查消息内容");
        boolean removed = message.getOp() == Operation.DELETE;
        P payload = message.getPayload();
        // 只有 DELETE 才允许空 payload 占位；非 DELETE 的空 payload 交给 SnapshotFiller 拒绝，
        // 避免 PAYLOAD 模式伪造空快照覆盖镜像表业务列。
        if (payload == null && removed) {
            payload = emptyPayload.get();
        }
        boolean deleted = removed || (payload != null
                && Integer.valueOf(BusConstants.DELETED).equals(deletedFlag.apply(payload)));
        return new Change<>(message.getEventId(), message.aggregateIdValue(), message.getTenantId(),
                message.getAggregateVersion(), message.getOp(), message.getSource(),
                message.getOccurredAt(), payload, deleted, removed,
                null, -1, -1L, message.getTraceId(), message.getSchemaVersion());
    }

    /**
     * 回查成功后带上整行；其余字段不变。仅消费端 ID 模式路径使用。
     *
     * @param loaded      回查到的整行
     * @param deletedFlag 从快照读取逻辑删除标记
     * @return 带完整快照的新实例
     */
    public Change<P> withPayload(P loaded, Function<P, Integer> deletedFlag) {
        boolean deleted = removed || (loaded != null
                && Integer.valueOf(BusConstants.DELETED).equals(deletedFlag.apply(loaded)));
        return new Change<>(eventId, id, tenantId, aggregateVersion, op, source, occurredAt, loaded,
                deleted, removed, topic, partition, offset, traceId, schemaVersion);
    }

    /**
     * 附上消息在 Kafka 中的位置。消费线程解析后调用，事件留痕与排查使用，其余字段不变。
     *
     * @param topic     来源 topic
     * @param partition 来源分区号
     * @param offset    来源位点
     * @return 带位置信息的新实例
     */
    public Change<P> withPosition(String topic, int partition, long offset) {
        return new Change<>(eventId, id, tenantId, aggregateVersion, op, source, occurredAt, payload,
                deleted, removed, topic, partition, offset, traceId, schemaVersion);
    }

    /** @return 事件稳定身份，用于日志与排查，不作为写入去重键 */
    public String getEventId() {
        return eventId;
    }

    /** @return 聚合主键 */
    public Long getId() {
        return id;
    }

    /** @return 租户 ID */
    public Long getTenantId() {
        return tenantId;
    }

    /** @return 该聚合的事务内递增版本，幂等与乱序保护使用本值 */
    public long getAggregateVersion() {
        return aggregateVersion;
    }

    /** @return 操作类型 */
    public Operation getOp() {
        return op;
    }

    /** @return 消息来源，仅用于监控与排查 */
    public ChangeSource getSource() {
        return source;
    }

    /** @return 事件写入时间 */
    public OffsetDateTime getOccurredAt() {
        return occurredAt;
    }

    /** @return 整行快照；消费端 ID 模式回查前可能为空 */
    public P getPayload() {
        return payload;
    }

    /** @return 本条变更写入后镜像行应视为已删除 */
    public boolean isDeleted() {
        return deleted;
    }

    /** @return 本条消息的操作类型是 {@link Operation#DELETE} */
    public boolean isRemoved() {
        return removed;
    }

    /** @return 来源 topic；直接构造时为 {@code null} */
    public String getTopic() {
        return topic;
    }

    /** @return 来源 Kafka 分区号；未知为 -1 */
    public int getPartition() {
        return partition;
    }

    /** @return 来源 Kafka 位点；未知为 -1 */
    public long getOffset() {
        return offset;
    }

    /** @return 生产端从 MDC 捕获的链路 ID；旧消息可能为 {@code null} */
    public String getTraceId() {
        return traceId;
    }

    /** @return 信封线协议版本；旧消息可能为 {@code null} */
    public Integer getSchemaVersion() {
        return schemaVersion;
    }
}
