package com.datasync.starter.delivery;

import com.datasync.common.ChangeSource;
import com.datasync.common.EnvelopeCodec;
import com.datasync.common.MessageEnvelope;
import com.datasync.common.Operation;
import com.datasync.starter.entity.OutboxEntry;

import java.time.ZoneId;
import java.util.Map;

/**
 * 从 outbox 行装配信封。纯内存转换，不回查业务表。
 * ID 模式须先由 {@link IdSnapshotHydrator} 把完整快照填进 {@code payloadJson}。
 */
public final class EnvelopeFactory {

    private final String domain;
    private final String producer;
    private final ZoneId zone;

    public EnvelopeFactory(String domain, String producer, ZoneId zone) {
        this.domain = domain;
        this.producer = producer;
        this.zone = zone;
    }

    @SuppressWarnings("unchecked")
    public MessageEnvelope<Object> assemble(OutboxEntry row) {
        Operation op = row.operation() == null ? Operation.UPDATE : row.operation();
        Object payload = EnvelopeCodec.readPayload(row.getPayloadJson(), Map.class);
        return MessageEnvelope.builder()
                .eventId(row.getEventId())
                .domain(domain)
                .schemaVersion(MessageEnvelope.SCHEMA_VERSION)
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
