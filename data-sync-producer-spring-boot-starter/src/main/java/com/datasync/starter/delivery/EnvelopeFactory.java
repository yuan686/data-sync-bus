package com.datasync.starter.delivery;

import com.datasync.common.ChangeSource;
import com.datasync.common.EnvelopeCodec;
import com.datasync.common.MessageEnvelope;
import com.datasync.common.Operation;
import com.datasync.common.PayloadMode;
import com.datasync.starter.entity.OutboxEntry;

import java.time.ZoneId;
import java.util.Map;

/**
 * 从 outbox 行装配信封。纯内存转换，不回查业务表。
 * PAYLOAD 使用 outbox 快照；ID 模式忽略 {@code {}}，非 DELETE 的 payload 为空。
 */
public final class EnvelopeFactory {

    private final String domain;
    private final String producer;
    private final ZoneId zone;
    private final PayloadMode payloadMode;

    public EnvelopeFactory(String domain, String producer, ZoneId zone) {
        this(domain, producer, zone, PayloadMode.PAYLOAD);
    }

    public EnvelopeFactory(String domain, String producer, ZoneId zone, PayloadMode payloadMode) {
        this.domain = domain;
        this.producer = producer;
        this.zone = zone;
        this.payloadMode = payloadMode == null ? PayloadMode.PAYLOAD : payloadMode;
    }

    @SuppressWarnings("unchecked")
    public MessageEnvelope<Object> assemble(OutboxEntry row) {
        Operation op = row.operation() == null ? Operation.UPDATE : row.operation();
        Object payload;
        int schemaVersion;
        if (payloadMode.idMode()) {
            schemaVersion = MessageEnvelope.SCHEMA_VERSION_ID;
            payload = op == Operation.DELETE ? Map.of() : null;
        } else {
            schemaVersion = row.getSchemaVersion() == null ? MessageEnvelope.SCHEMA_VERSION : row.getSchemaVersion();
            payload = EnvelopeCodec.readPayload(row.getPayloadJson(), Map.class);
        }
        return MessageEnvelope.builder()
                .eventId(row.getEventId())
                .domain(domain)
                .schemaVersion(schemaVersion)
                .tenantId(row.getTenantId())
                .aggregateId(String.valueOf(row.getAggregateId()))
                .aggregateVersion(row.getAggregateVersion() == null ? 0L : row.getAggregateVersion())
                .op(op)
                .source(row.changeSource() == null ? ChangeSource.CHANGE : row.changeSource())
                .occurredAt(row.getCreatedTime() == null ? null : row.getCreatedTime().atZone(zone).toOffsetDateTime())
                .traceId(row.getTraceId())
                .producer(producer)
                .payload(payload)
                .build();
    }
}
