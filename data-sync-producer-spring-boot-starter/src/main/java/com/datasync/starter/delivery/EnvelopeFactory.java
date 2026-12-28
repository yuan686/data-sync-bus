package com.datasync.starter.delivery;

import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.envelope.EnvelopeCodec;
import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.envelope.Operation;
import com.datasync.starter.entity.OutboxEntry;

import java.time.ZoneId;
import java.util.Map;

/**
 * 从 outbox 行装配 Kafka 信封。纯内存转换。
 * ID 模式须先由 {@link IdSnapshotHydrator} 把完整快照填进 {@code payloadJson}。
 * 投递到 Kafka 的 {@code schemaVersion} 固定为 {@link com.datasync.common.envelope.MessageEnvelope#SCHEMA_VERSION}。
 *
 * @author yuan686
 */
public final class EnvelopeFactory {

    private final String domain;
    private final String producer;
    private final ZoneId zone;

    /**
     * @param domain   数据域
     * @param producer 写入信封的生产者服务名
     * @param zone     {@code occurredAt} 使用的时区
     */
    public EnvelopeFactory(String domain, String producer, ZoneId zone) {
        this.domain = domain;
        this.producer = producer;
        this.zone = zone;
    }

    /**
     * 装配 Kafka 信封。{@code schemaVersion} 固定为 2，即使 outbox 行仍是 ID 模式标记 3。
     *
     * @param row 已领取的 outbox 行；ID 模式须已回查完整快照
     * @return 待发送信封
     */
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
                .producer(row.getProducer() == null || row.getProducer().isBlank()
                        ? producer : row.getProducer())
                .payload(payload)
                .build();
    }
}
