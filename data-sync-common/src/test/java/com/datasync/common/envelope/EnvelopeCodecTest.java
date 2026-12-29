package com.datasync.common.envelope;

import org.junit.jupiter.api.Test;

import java.time.OffsetDateTime;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证 EnvelopeCodec 的行为。
 * @author yuan686
 */
class EnvelopeCodecTest {

    @Test
    void v2EnvelopeRoundTripDoesNotEmitLegacyFields() {
        MessageEnvelope<Map<?, ?>> envelope = MessageEnvelope.<Map<?, ?>>builder()
                .eventId("1987654321098765432").domain("property").schemaVersion(MessageEnvelope.SCHEMA_VERSION)
                .tenantId(1L).aggregateId("10086").aggregateVersion(7L)
                .op(Operation.SNAPSHOT).source(ChangeSource.REPUBLISH)
                .occurredAt(OffsetDateTime.parse("2026-12-21T10:30:00.123+08:00"))
                .traceId("trace-1").producer("property-service")
                .payload(Map.of("id", 10086)).build();

        String json = EnvelopeCodec.write(envelope);
        assertFalse(json.contains("\"seq\""));
        assertFalse(json.contains("\"rowHash\""));
        assertTrue(json.contains("\"aggregateVersion\":7"));

        MessageEnvelope<Map> read = EnvelopeCodec.read(json, Map.class);
        assertEquals("1987654321098765432", read.getEventId());
        assertEquals(7L, read.getAggregateVersion());
        assertEquals(Operation.SNAPSHOT, read.getOp());
        assertEquals("trace-1", read.getTraceId());
        assertEquals(2, read.getSchemaVersion());
    }

    @Test
    void readsLegacyV1MessageToleratingRemovedFields() {
        String v1 = "{\"eventId\":\"11\",\"domain\":\"property\",\"schemaVersion\":1,\"seq\":42,"
                + "\"rowHash\":\"abc\",\"tenantId\":1,\"aggregateId\":\"10086\",\"op\":\"UPDATE\","
                + "\"source\":\"CHANGE\",\"payload\":{\"id\":10086}}";
        MessageEnvelope<Map> read = EnvelopeCodec.read(v1, Map.class);
        assertEquals(1, read.getSchemaVersion());
        assertEquals(0L, read.getAggregateVersion());
        assertNotNull(read.getPayload());
        assertEquals("UPDATE", read.getOp().value());
    }

    @Test
    void snapshotOperationIsKnownWireValue() {
        assertEquals(Operation.SNAPSHOT, Operation.of("snapshot"));
        assertEquals("SNAPSHOT", Operation.SNAPSHOT.value());
    }

    @Test
    void emptyPayloadReadsAsEmptyObject() {
        assertEquals(Map.of(), EnvelopeCodec.readEmptyPayload(Map.class));
    }
}
