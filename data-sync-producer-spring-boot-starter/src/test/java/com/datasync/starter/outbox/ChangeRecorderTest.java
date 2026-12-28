package com.datasync.starter.outbox;

import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.envelope.Operation;
import com.datasync.starter.support.BusinessException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/**
 * 验证 ChangeRecorder 的行为。
 * @author yuan686
 */
class ChangeRecorderTest {

    private final OutboxWriter writer = mock(OutboxWriter.class);
    private final OutboxNotification notification = mock(OutboxNotification.class);
    private final ChangeRecorder recorder = new ChangeRecorder(writer, notification, "property", "房产", 204800);

    @AfterEach
    void clearTransaction() {
        TransactionSynchronizationManager.clear();
    }

    @Test
    void recordsSnapshotInActiveTransaction() {
        beginTransaction();
        recorder.record(1L, 10086L, Operation.UPDATE, Map.of("id", 10086));
        verify(writer, never()).write(any(), any(), any(), any(), any());
        fireBeforeCommit();

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<Long, OutboxWrite>> items = ArgumentCaptor.forClass(Map.class);
        verify(writer).write(eq("property"), eq(1L), items.capture(), eq(ChangeSource.CHANGE), any());
        assertTrue(items.getValue().get(10086L).payloadJson().contains("\"id\":10086"));
        verify(notification).afterCommit();
    }

    @Test
    void rejectsWriteOutsideTransaction() {
        assertThrows(IllegalStateException.class,
                () -> recorder.record(1L, 10086L, Operation.CREATE, Map.of("id", 10086)));
        verify(writer, never()).write(any(), any(), any(), any(), any());
    }

    @Test
    void loaderOverloadRunsInsideTransaction() {
        beginTransaction();
        recorder.record(1L, 10086L, Operation.CREATE, id -> Map.of("id", id));
        fireBeforeCommit();
        verify(writer).write(eq("property"), eq(1L), any(), eq(ChangeSource.CHANGE), any());
    }

    @Test
    void sameTransactionSameAggregateMergesToOneWrite() {
        beginTransaction();
        recorder.record(1L, 10086L, Operation.CREATE, Map.of("id", 10086, "n", 1));
        recorder.record(1L, 10086L, Operation.UPDATE, Map.of("id", 10086, "n", 2));
        fireBeforeCommit();

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<Long, OutboxWrite>> items = ArgumentCaptor.forClass(Map.class);
        verify(writer, times(1)).write(eq("property"), eq(1L), items.capture(), eq(ChangeSource.CHANGE), any());
        assertEquals(Operation.CREATE, items.getValue().get(10086L).op());
        assertTrue(items.getValue().get(10086L).payloadJson().contains("\"n\":2"));
    }

    @Test
    void rejectsOversizeSnapshot() {
        beginTransaction();
        ChangeRecorder small = new ChangeRecorder(writer, notification, "property", "房产", 10);
        String tooBig = "x".repeat(64);
        assertThrows(BusinessException.class, () -> small.record(1L, 10086L, Operation.UPDATE, tooBig));
        verify(writer, never()).write(any(), any(), any(), any(), any());
    }

    @Test
    void sameTransactionDifferentTenantsWriteSeparately() {
        beginTransaction();
        recorder.record(1L, 10086L, Operation.UPDATE, Map.of("id", 10086));
        recorder.record(2L, 10087L, Operation.UPDATE, Map.of("id", 10087));
        fireBeforeCommit();
        verify(writer).write(eq("property"), eq(1L), any(), eq(ChangeSource.CHANGE), any());
        verify(writer).write(eq("property"), eq(2L), any(), eq(ChangeSource.CHANGE), any());
    }

    @Test
    void rejectsMixedTenantOnSameAggregate() {
        beginTransaction();
        recorder.record(1L, 10086L, Operation.UPDATE, Map.of("id", 10086));
        assertThrows(BusinessException.class,
                () -> recorder.record(2L, 10086L, Operation.UPDATE, Map.of("id", 10086)));
    }

    @Test
    void customLoaderIsUsedEvenWhenDataDomainExists() {
        beginTransaction();
        com.datasync.starter.domain.DataDomain<?> dataDomain = mock(com.datasync.starter.domain.DataDomain.class);
        ChangeRecorder withDomain = new ChangeRecorder(writer, notification, "property", "房产", 204800,
                dataDomain, com.datasync.common.envelope.PayloadMode.PAYLOAD);
        withDomain.record(1L, 10086L, Operation.CREATE, id -> Map.of("id", id, "from", "loader"));
        fireBeforeCommit();
        verify(dataDomain, never()).loadSnapshot(any());
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<Long, OutboxWrite>> items = ArgumentCaptor.forClass(Map.class);
        verify(writer).write(eq("property"), eq(1L), items.capture(), eq(ChangeSource.CHANGE), any());
        assertTrue(items.getValue().get(10086L).payloadJson().contains("\"from\":\"loader\""));
    }

    @Test
    void idModeReloadDoesNotLoadSnapshot() {
        beginTransaction();
        com.datasync.starter.domain.DataDomain<?> dataDomain = mock(com.datasync.starter.domain.DataDomain.class);
        ChangeRecorder idRecorder = new ChangeRecorder(writer, notification, "property", "房产", 204800,
                dataDomain, com.datasync.common.envelope.PayloadMode.ID);
        idRecorder.recordReload(1L, java.util.List.of(10086L), Operation.UPDATE);
        fireBeforeCommit();
        verify(dataDomain, never()).loadSnapshot(any());
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Map<Long, OutboxWrite>> items = ArgumentCaptor.forClass(Map.class);
        verify(writer).write(eq("property"), eq(1L), items.capture(), eq(ChangeSource.CHANGE), any());
        assertEquals("{}", items.getValue().get(10086L).payloadJson());
    }

    @Test
    void noWriterMeansNoop() {
        ChangeRecorder disabled = new ChangeRecorder(null, notification, "property", "房产", 204800);
        disabled.record(1L, 10086L, Operation.UPDATE, Map.of("id", 1));
        verify(writer, never()).write(any(), any(), any(), any(), any());
    }

    private static void beginTransaction() {
        TransactionSynchronizationManager.setActualTransactionActive(true);
        TransactionSynchronizationManager.initSynchronization();
    }

    private static void fireBeforeCommit() {
        for (TransactionSynchronization synchronization : TransactionSynchronizationManager.getSynchronizations()) {
            synchronization.beforeCommit(false);
        }
    }
}
