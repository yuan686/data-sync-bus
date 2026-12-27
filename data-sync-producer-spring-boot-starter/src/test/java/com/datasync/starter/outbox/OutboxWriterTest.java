package com.datasync.starter.outbox;

import com.datasync.common.ChangeSource;
import com.datasync.common.Operation;
import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.entity.OutboxEntry;
import com.datasync.starter.mapper.AggregateVersionMapper;
import com.datasync.starter.republish.RealtimeOverrideTracker;
import com.datasync.starter.support.SnowflakeIdGenerator;
import com.datasync.starter.support.BusinessException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 验证 OutboxWriter 的行为。
 * @author yuan686
 */
class OutboxWriterTest {

    private final SnowflakeIdGenerator ids = mock(SnowflakeIdGenerator.class);
    private final AggregateVersionMapper versionMapper = mock(AggregateVersionMapper.class);
    private final OutboxStore store = mock(OutboxStore.class);
    @SuppressWarnings("unchecked")
    private final ObjectProvider<RealtimeOverrideTracker> overrides = mock(ObjectProvider.class);
    private final OutboxWriter writer = new OutboxWriter(ids, versionMapper, store, overrides, "property-service", 8);

    @AfterEach
    void clearTransaction() {
        TransactionSynchronizationManager.clear();
    }

    @Test
    void incrementsVersionAndWritesSnapshotInTransaction() {
        AtomicLong sequence = new AtomicLong(1000);
        when(ids.nextId()).thenAnswer(inv -> sequence.getAndIncrement());
        when(versionMapper.incrementAndGetBatch(anyString(), any(), any(), org.mockito.ArgumentMatchers.anyInt()))
                .thenReturn(Map.of(10086L, 7L, 10087L, 8L));
        beginTransaction();

        Map<Long, String> payloads = new LinkedHashMap<>();
        payloads.put(10086L, "{\"id\":10086}");
        payloads.put(10087L, "{\"id\":10087}");
        writer.write("property", 1L, payloads, Operation.SNAPSHOT, ChangeSource.REPUBLISH, "trace-1");

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Collection<OutboxEntry>> captor = ArgumentCaptor.forClass(Collection.class);
        verify(store).insert(captor.capture());
        assertEquals(2, captor.getValue().size());
        OutboxEntry first = captor.getValue().iterator().next();
        assertEquals(7L, first.getAggregateVersion());
        assertEquals(Math.floorMod(10086L, 8), first.getShard());
        assertEquals("SNAPSHOT", first.getOp());
        assertEquals("REPUBLISH", first.getSource());
        assertEquals(2, first.getSchemaVersion());
        assertEquals("trace-1", first.getTraceId());
        assertTrue(first.getEventId().matches("\\d+"));
        verify(versionMapper).incrementAndGetBatch(anyString(), any(), any(), org.mockito.ArgumentMatchers.anyInt());
    }

    @Test
    void splitsLargeBatchIntoChunks() {
        AtomicLong sequence = new AtomicLong(1);
        when(ids.nextId()).thenAnswer(inv -> sequence.getAndIncrement());
        when(versionMapper.incrementAndGetBatch(anyString(), any(), any(), org.mockito.ArgumentMatchers.anyInt()))
                .thenAnswer(inv -> {
                    java.util.Collection<Long> ids = inv.getArgument(1);
                    Map<Long, Long> versions = new LinkedHashMap<>();
                    ids.forEach(id -> versions.put(id, 1L));
                    return versions;
                });
        beginTransaction();
        Map<Long, String> payloads = new LinkedHashMap<>();
        for (long i = 1; i <= 1001; i++) {
            payloads.put(i, "{}");
        }
        writer.write("property", 1L, payloads, Operation.CREATE, ChangeSource.CHANGE, null);
        verify(store, times(2)).insert(anyCollection());
    }

    @Test
    void rejectsWriteOutsideTransaction() {
        assertThrows(IllegalStateException.class,
                () -> writer.write("property", 1L, Map.of(1L, "{}"), Operation.CREATE, ChangeSource.CHANGE, null));
    }

    @Test
    void rejectsOversizedSnapshotBeforeAdvancingVersionsOrInsertingOutboxRows() {
        SyncProperties properties = new SyncProperties();
        properties.setDomain("property");
        properties.setDomainMaxMessageBytes(Map.of("property", 32));
        OutboxWriter bounded = new OutboxWriter(ids, versionMapper, store, overrides, "property-service", 8,
                properties);
        beginTransaction();

        BusinessException failure = assertThrows(BusinessException.class, () -> bounded.write("property", 1L,
                Map.of(1L, "{\"id\":1001,\"name\":\"over-limit-snapshot\"}"), Operation.SNAPSHOT,
                ChangeSource.REPUBLISH, null));

        assertTrue(failure.getMessage().contains("超过消息上限 32 字节"));
        verify(versionMapper, times(0)).incrementAndGetBatch(anyString(), any(), any(),
                org.mockito.ArgumentMatchers.anyInt());
        verify(store, times(0)).insert(anyCollection());
    }

    private static void beginTransaction() {
        TransactionSynchronizationManager.setActualTransactionActive(true);
    }

    @SuppressWarnings("unchecked")
    private static Collection<OutboxEntry> anyCollection() {
        return org.mockito.ArgumentMatchers.any(Collection.class);
    }
}
