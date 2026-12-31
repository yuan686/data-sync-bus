package com.datasync.starter.delivery;

import com.datasync.starter.entity.OutboxEntry;
import com.datasync.starter.mapper.DeadLetterMapper;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.support.SnowflakeIdGenerator;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DeadlockLoserDataAccessException;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 验证 RelayStateService 的行为。
 * @author yuan686
 */
class RelayStateServiceTest {

    private final OutboxStore store = mock(OutboxStore.class);
    private final DeadLetterMapper deadLetterMapper = mock(DeadLetterMapper.class);
    private final SnowflakeIdGenerator ids = mock(SnowflakeIdGenerator.class);
    private final RelayStateService service = new RelayStateService(store, deadLetterMapper, ids);

    @Test
    void claimMarksRowsInflightWithLeaseToken() {
        OutboxEntry row = new OutboxEntry();
        row.setId(11L);
        row.setAggregateId(10086L);
        when(store.selectClaimable("house", 3, 500)).thenReturn(List.of(row));
        when(store.markInflight(any(), any(), anyLong())).thenReturn(1);

        List<OutboxEntry> claimed = service.claim("house", 3, 500, 45000);

        assertEquals(1, claimed.size());
        ArgumentCaptor<String> token = ArgumentCaptor.forClass(String.class);
        verify(store).markInflight(eq(List.of(11L)), token.capture(), eq(45000L));
        assertFalse(token.getValue().isEmpty());
        assertEquals(token.getValue(), row.getClaimToken());
        verify(store, times(1)).selectClaimable("house", 3, 500);
    }

    @Test
    void emptyClaimDoesNotWrite() {
        when(store.selectClaimable("house", 3, 500)).thenReturn(List.of());
        assertTrue(service.claim("house", 3, 500, 45000).isEmpty());
        verify(store, never()).markInflight(any(), any(), anyLong());
    }

    @Test
    void sweepRecyclesExpiredLeasesWithBoundedLimit() {
        when(store.sweepExpiredLeases("house", 500)).thenReturn(2);
        assertEquals(2, service.sweepExpiredLeases("house"));
        verify(store).sweepExpiredLeases("house", 500);
    }

    @Test
    void claimRetriesDeadlockThenSucceeds() {
        TransactionTemplate tx = mock(TransactionTemplate.class);
        AtomicInteger calls = new AtomicInteger();
        doAnswer(invocation -> {
            if (calls.getAndIncrement() == 0) {
                throw new DeadlockLoserDataAccessException("deadlock", new RuntimeException("restart"));
            }
            Consumer<TransactionStatus> callback = invocation.getArgument(0);
            callback.accept(null);
            return null;
        }).when(tx).executeWithoutResult(any());
        RelayStateService retrying = new RelayStateService(store, deadLetterMapper, ids, tx);
        OutboxEntry row = new OutboxEntry();
        row.setId(11L);
        when(store.selectClaimable("house", 3, 500)).thenReturn(List.of(row));
        when(store.markInflight(any(), any(), anyLong())).thenReturn(1);

        List<OutboxEntry> claimed = retrying.claim("house", 3, 500, 45000);

        assertEquals(1, claimed.size());
        verify(tx, times(2)).executeWithoutResult(any());
    }

    /** MySQL 1213 在 Spring 6.x 被翻译为 CannotAcquireLockException，必须与 DeadlockLoser 一样触发重试。 */
    @Test
    void claimRetriesCannotAcquireLockThenSucceeds() {
        TransactionTemplate tx = mock(TransactionTemplate.class);
        AtomicInteger calls = new AtomicInteger();
        doAnswer(invocation -> {
            if (calls.getAndIncrement() == 0) {
                throw new CannotAcquireLockException("Deadlock found when trying to get lock");
            }
            Consumer<TransactionStatus> callback = invocation.getArgument(0);
            callback.accept(null);
            return null;
        }).when(tx).executeWithoutResult(any());
        RelayStateService retrying = new RelayStateService(store, deadLetterMapper, ids, tx);
        OutboxEntry row = new OutboxEntry();
        row.setId(12L);
        when(store.selectClaimable("house", 3, 500)).thenReturn(List.of(row));
        when(store.markInflight(any(), any(), anyLong())).thenReturn(1);

        List<OutboxEntry> claimed = retrying.claim("house", 3, 500, 45000);

        assertEquals(1, claimed.size());
        verify(tx, times(2)).executeWithoutResult(any());
    }

    @Test
    void claimRetriesWhenInflightUpdateLosesRaceAndFailsAfterMaxAttempts() {
        OutboxEntry row = new OutboxEntry();
        row.setId(21L);
        when(store.selectClaimable("house", 3, 500)).thenReturn(List.of(row));
        when(store.markInflight(any(), any(), anyLong())).thenReturn(0);

        assertThrows(CannotAcquireLockException.class, () -> service.claim("house", 3, 500, 45000));

        verify(store, times(3)).selectClaimable("house", 3, 500);
        verify(store, times(3)).markInflight(any(), any(), anyLong());
    }
}
