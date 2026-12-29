package com.datasync.consumer.mirror;

import com.datasync.common.domain.DomainKey;
import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.envelope.Operation;
import com.datasync.common.envelope.PayloadMode;
import com.datasync.consumer.change.Change;

import org.junit.jupiter.api.Test;

import java.util.Collection;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证 SnapshotFiller 的行为。
 * @author yuan686
 */
class SnapshotFillerTest {

    @Test
    void payloadRejectsEmptyNonDeletePayload() {
        SnapshotFiller<Map<String, Object>> filler = new SnapshotFiller<>(PayloadMode.PAYLOAD, null, payload -> 0);
        Change<Map<String, Object>> change = change(Operation.UPDATE, null, 3);
        IllegalStateException error = assertThrows(IllegalStateException.class, () -> filler.fill(List.of(change)));
        assertTrue(error.getMessage().contains("PAYLOAD"));
    }

    @Test
    void idModeLoadsSnapshotAndSkipsDelete() {
        SnapshotFiller<Map<String, Object>> filler =
                new SnapshotFiller<>(PayloadMode.ID, loader(Map.of(10086L, Map.of("id", 10086, "isDeleted", 0))),
                        payload -> (Integer) payload.get("isDeleted"));
        List<Change<Map<String, Object>>> filled = filler.fill(List.of(
                change(Operation.UPDATE, null, 3),
                change(Operation.DELETE, null, 3)));
        assertEquals(10086, filled.get(0).getPayload().get("id"));
        assertTrue(filled.get(1).isRemoved());
    }

    @Test
    void idModeMissingRowFails() {
        SnapshotFiller<Map<String, Object>> filler =
                new SnapshotFiller<>(PayloadMode.ID, loader(Map.of()), payload -> 0);
        assertThrows(IllegalStateException.class, () -> filler.fill(List.of(change(Operation.UPDATE, null, 3))));
    }

    private static SnapshotLoader<Map<String, Object>> loader(Map<Long, Map<String, Object>> rows) {
        return new SnapshotLoader<>() {
            @Override
            public DomainKey<Map<String, Object>> domain() {
                return DomainKey.of("property", payloadType());
            }

            @Override
            public Map<Long, Map<String, Object>> load(Collection<Long> ids) {
                return rows;
            }

            @SuppressWarnings("unchecked")
            private Class<Map<String, Object>> payloadType() {
                return (Class<Map<String, Object>>) (Class<?>) Map.class;
            }
        };
    }

    private static Change<Map<String, Object>> change(Operation op, Map<String, Object> payload, int schemaVersion) {
        MessageEnvelope<Map<String, Object>> envelope = MessageEnvelope.<Map<String, Object>>builder()
                .eventId("e-1").domain("property").schemaVersion(schemaVersion).tenantId(1L)
                .aggregateId("10086").aggregateVersion(1).op(op).source(ChangeSource.CHANGE).payload(payload).build();
        return Change.of(envelope, Map::of, row -> 0);
    }
}
