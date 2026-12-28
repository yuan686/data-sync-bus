package com.datasync.starter.delivery;

import com.datasync.common.envelope.PayloadMode;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.entity.OutboxEntry;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 验证 IdSnapshotHydrator 的行为。
 * @author yuan686
 */
class IdSnapshotHydratorTest {

    private final DataDomain<Map<String, Object>> dataDomain = mock(DataDomain.class);

    @Test
    void payloadModeDoesNotReload() {
        IdSnapshotHydrator hydrator = new IdSnapshotHydrator("property", PayloadMode.PAYLOAD, dataDomain);
        OutboxEntry row = row(1L, "UPDATE", "{\"id\":10086}");

        IdSnapshotHydrator.HydrateOutcome outcome = hydrator.fill(List.of(row));

        assertEquals(List.of(row), outcome.ready());
        assertTrue(outcome.retryable().isEmpty());
        verify(dataDomain, never()).loadSnapshot(any());
    }

    @Test
    void idModeLoadsDomainSnapshotIntoPayload() {
        when(dataDomain.loadSnapshot(any())).thenReturn(Map.of(10086L, Map.of("id", 10086, "name", "A")));
        IdSnapshotHydrator hydrator = new IdSnapshotHydrator("property", PayloadMode.ID, dataDomain);
        OutboxEntry row = row(1L, "UPDATE", "{}");

        IdSnapshotHydrator.HydrateOutcome outcome = hydrator.fill(List.of(row));

        assertEquals(1, outcome.ready().size());
        assertTrue(outcome.retryable().isEmpty());
        assertTrue(row.getPayloadJson().contains("\"name\":\"A\""));
    }

    @Test
    void deleteDoesNotReload() {
        IdSnapshotHydrator hydrator = new IdSnapshotHydrator("property", PayloadMode.ID, dataDomain);
        OutboxEntry row = row(1L, "DELETE", "{}");

        IdSnapshotHydrator.HydrateOutcome outcome = hydrator.fill(List.of(row));

        assertEquals(List.of(row), outcome.ready());
        verify(dataDomain, never()).loadSnapshot(any());
    }

    @Test
    void missingSnapshotIsRetryableAndNotTreatedAsEmpty() {
        when(dataDomain.loadSnapshot(any())).thenReturn(Map.of());
        IdSnapshotHydrator hydrator = new IdSnapshotHydrator("property", PayloadMode.ID, dataDomain);
        OutboxEntry row = row(1L, "UPDATE", "{}");

        IdSnapshotHydrator.HydrateOutcome outcome = hydrator.fill(List.of(row));

        assertTrue(outcome.ready().isEmpty());
        assertEquals(1, outcome.retryable().size());
        assertEquals("{}", row.getPayloadJson());
    }

    private static OutboxEntry row(long id, String op, String payload) {
        OutboxEntry row = new OutboxEntry();
        row.setId(id);
        row.setAggregateId(10086L);
        row.setOp(op);
        row.setPayloadJson(payload);
        return row;
    }
}
