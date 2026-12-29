package com.datasync.consumer.change;

import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.envelope.EnvelopeCodec;
import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.envelope.Operation;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证 Change 的行为。
 * @author yuan686
 */
class ChangeTest {

    @Test
    void carriesEventIdAndAggregateVersion() {
        MessageEnvelope<Map> envelope = MessageEnvelope.<Map>builder()
                .eventId("e-1").domain("property").schemaVersion(2).tenantId(1L).aggregateId("10086")
                .aggregateVersion(7L).op(Operation.UPDATE).source(ChangeSource.CHANGE)
                .payload(Map.of("id", 10086, "isDeleted", 0)).build();

        Change<Map> change = Change.of(envelope, Map::of, payload -> (Integer) payload.get("isDeleted"));

        assertEquals("e-1", change.getEventId());
        assertEquals(7L, change.getAggregateVersion());
        assertEquals(10086L, change.getId());
        assertFalse(change.isDeleted());
    }

    @Test
    void snapshotOperationSurvivesWireRoundTrip() {
        MessageEnvelope<Map> envelope = MessageEnvelope.<Map>builder()
                .eventId("e-2").domain("property").schemaVersion(2).tenantId(1L).aggregateId("10086")
                .aggregateVersion(8L).op(Operation.SNAPSHOT).source(ChangeSource.REPUBLISH)
                .payload(Map.of("id", 10086)).build();

        MessageEnvelope<Map> read = EnvelopeCodec.read(EnvelopeCodec.write(envelope), Map.class);
        Change<Map> change = Change.of(read, Map::of, payload -> 0);

        assertEquals(Operation.SNAPSHOT, change.getOp());
        assertEquals(ChangeSource.REPUBLISH, change.getSource());
        assertTrue(change.getAggregateVersion() > 0);
    }

    @Test
    void legacyV1MessageIsToleratedWithVersionZero() {
        String v1 = "{\"eventId\":\"e-3\",\"domain\":\"property\",\"schemaVersion\":1,\"seq\":42,"
                + "\"rowHash\":\"ignored\",\"tenantId\":1,\"aggregateId\":\"10086\",\"op\":\"UPDATE\","
                + "\"source\":\"CHANGE\",\"payload\":{\"id\":10086}}";
        Change<Map> change = Change.of(EnvelopeCodec.read(v1, Map.class), Map::of, payload -> 0);
        assertEquals(0L, change.getAggregateVersion());
        assertEquals("e-3", change.getEventId());
    }

    @Test
    void nonDeleteNullPayloadIsNotFakedAsEmptySnapshot() {
        MessageEnvelope<Map> envelope = MessageEnvelope.<Map>builder()
                .eventId("e-4").domain("property").schemaVersion(2).tenantId(1L).aggregateId("10086")
                .aggregateVersion(2L).op(Operation.UPDATE).payload(null).build();

        Change<Map> change = Change.of(envelope, Map::of, payload -> 0);

        assertFalse(change.isRemoved());
        org.junit.jupiter.api.Assertions.assertNull(change.getPayload());
    }

    @Test
    void missingEventIdIsPoisonMessage() {
        MessageEnvelope<Map> envelope = MessageEnvelope.<Map>builder()
                .domain("property").tenantId(1L).aggregateId("10086").op(Operation.UPDATE)
                .payload(Map.of("id", 10086)).build();
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class,
                () -> Change.of(envelope, Map::of, payload -> 0));
        assertTrue(error.getMessage().contains("eventId") && error.getMessage().contains("不能为空"));
    }
}
