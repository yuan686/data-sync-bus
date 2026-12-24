package com.datasync.consumer;

import com.datasync.common.ChangeSource;
import com.datasync.common.MessageEnvelope;
import com.datasync.common.Operation;

import java.time.OffsetDateTime;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * 一条变更，即一条总线消息的整行快照。字段全部 final，构造后不可改写。
 *
 * <p>v2 起幂等键为 {@link #eventId}，顺序控制用 {@link #aggregateVersion}；
 * rowHash 仅作观测（D-05），不参与任何覆盖条件。读取 v1 消息时 aggregateVersion=0，
 * 按存量消息消费完处理（D-01）。</p>
 *
 * @param <P> 整行内容
 */
public class Change<P> {

    private final String eventId;
    private final Long id;
    private final Long tenantId;
    private final long aggregateVersion;
    private final Operation op;
    private final ChangeSource source;
    private final String rowHash;
    private final OffsetDateTime occurredAt;
    private final P payload;
    private final boolean deleted;
    private final boolean removed;

    protected Change(Change<P> other) {
        this.eventId = other.eventId;
        this.id = other.id;
        this.tenantId = other.tenantId;
        this.aggregateVersion = other.aggregateVersion;
        this.op = other.op;
        this.source = other.source;
        this.rowHash = other.rowHash;
        this.occurredAt = other.occurredAt;
        this.payload = other.payload;
        this.deleted = other.deleted;
        this.removed = other.removed;
    }

    private Change(String eventId, Long id, Long tenantId, long aggregateVersion, Operation op, ChangeSource source,
                   String rowHash, OffsetDateTime occurredAt, P payload, boolean deleted, boolean removed) {
        this.eventId = eventId;
        this.id = id;
        this.tenantId = tenantId;
        this.aggregateVersion = aggregateVersion;
        this.op = op;
        this.source = source;
        this.rowHash = rowHash;
        this.occurredAt = occurredAt;
        this.payload = payload;
        this.deleted = deleted;
        this.removed = removed;
    }

    /** 由消息信封构造，缺 eventId/aggregateId/tenantId/op 视为毒消息。 */
    public static <P> Change<P> of(MessageEnvelope<P> message, Supplier<P> emptyPayload,
                                   Function<P, Integer> deletedFlag) {
        require(message.getEventId(), "eventId");
        require(message.getAggregateId(), "aggregateId");
        require(message.getTenantId(), "tenantId");
        require(message.getOp(), "op");
        boolean removed = message.getOp() == Operation.DELETE;
        P payload = message.getPayload();
        // 只有 DELETE 才允许空 payload 占位；非 DELETE 的空 payload 交给 SnapshotFiller 拒绝，
        // 避免 PAYLOAD 模式伪造空快照覆盖镜像表业务列。
        if (payload == null && removed) {
            payload = emptyPayload.get();
        }
        boolean deleted = removed || (payload != null && Integer.valueOf(1).equals(deletedFlag.apply(payload)));
        return new Change<>(message.getEventId(), message.aggregateIdValue(), message.getTenantId(),
                message.getAggregateVersion(), message.getOp(), message.getSource(), null,
                message.getOccurredAt(), payload, deleted, removed);
    }

    /** 回查成功后带上整行；其余字段不变。 */
    public Change<P> withPayload(P loaded, Function<P, Integer> deletedFlag) {
        boolean deleted = removed || (loaded != null && Integer.valueOf(1).equals(deletedFlag.apply(loaded)));
        return new Change<>(eventId, id, tenantId, aggregateVersion, op, source, rowHash, occurredAt, loaded,
                deleted, removed);
    }

    private static void require(Object value, String field) {
        if (value == null) {
            throw new IllegalArgumentException("消息字段 " + field + " 不能为空，请检查消息内容");
        }
    }

    public String getEventId() {
        return eventId;
    }

    public Long getId() {
        return id;
    }

    public Long getTenantId() {
        return tenantId;
    }

    public long getAggregateVersion() {
        return aggregateVersion;
    }

    public Operation getOp() {
        return op;
    }

    public ChangeSource getSource() {
        return source;
    }

    /** 仅观测，不参与覆盖条件（D-05）。 */
    public String getRowHash() {
        return rowHash;
    }

    public OffsetDateTime getOccurredAt() {
        return occurredAt;
    }

    public P getPayload() {
        return payload;
    }

    public boolean isDeleted() {
        return deleted;
    }

    public boolean isRemoved() {
        return removed;
    }
}
