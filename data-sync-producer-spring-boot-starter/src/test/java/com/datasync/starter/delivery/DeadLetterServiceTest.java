package com.datasync.starter.delivery;

import com.datasync.starter.entity.DeadLetter;
import com.datasync.starter.entity.OutboxEntry;
import com.datasync.starter.mapper.DeadLetterMapper;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.support.SnowflakeIdGenerator;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 验证 DeadLetterService 的行为。
 * @author yuan686
 */
class DeadLetterServiceTest {

    private final DeadLetterMapper mapper = mock(DeadLetterMapper.class);
    private final OutboxStore store = mock(OutboxStore.class);
    private final DeadLetterService service = new DeadLetterService(mapper, store);

    @Test
    void replaysActiveOutboxRowWithoutRebuilding() {
        DeadLetter letter = letter();
        when(mapper.selectById(7L)).thenReturn(letter);
        when(store.restoreByEventId("e-7", 8)).thenReturn(1);
        when(mapper.markReplayed(org.mockito.ArgumentMatchers.eq(7L),
                org.mockito.ArgumentMatchers.any(java.time.LocalDateTime.class))).thenReturn(1);

        assertTrue(service.replay(7L));

        verify(store, never()).insert(org.mockito.ArgumentMatchers.<com.datasync.starter.entity.OutboxEntry>anyCollection());
        verify(mapper).markReplayed(org.mockito.ArgumentMatchers.eq(7L),
                org.mockito.ArgumentMatchers.any(java.time.LocalDateTime.class));
    }

    @Test
    void alreadyReplayedLetterIsIgnored() {
        DeadLetter letter = letter();
        letter.setReplayStatus(1);
        when(mapper.selectById(7L)).thenReturn(letter);

        assertFalse(service.replay(7L));
        verify(store, never()).restoreByEventId(org.mockito.ArgumentMatchers.anyString(),
                org.mockito.ArgumentMatchers.anyInt());
    }

    @Test
    void rebuildsRowWithGeneratedIdAndRecalculatedShard() {
        DeadLetter letter = letter();
        letter.setAggregateId(10009L);
        SnowflakeIdGenerator ids = mock(SnowflakeIdGenerator.class);
        org.mockito.Mockito.when(ids.nextId()).thenReturn(99L);
        DeadLetterService service = new DeadLetterService(mapper, store, ids, 8);
        org.mockito.Mockito.when(mapper.selectById(7L)).thenReturn(letter);
        org.mockito.Mockito.when(store.restoreByEventId("e-7", 8)).thenReturn(0);
        org.mockito.Mockito.when(mapper.markReplayed(org.mockito.ArgumentMatchers.eq(7L),
                org.mockito.ArgumentMatchers.any(java.time.LocalDateTime.class))).thenReturn(1);

        assertTrue(service.replay(7L));

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<OutboxEntry>> captor = ArgumentCaptor.forClass(List.class);
        verify(store).insert(captor.capture());
        OutboxEntry row = captor.getValue().get(0);
        assertEquals(99L, row.getId());
        assertEquals("e-7", row.getEventId());
        assertEquals(Math.floorMod(10009L, 8), row.getShard());
    }

    @Test
    void lostRaceRollsBackOutboxRestoreAndReturnsFalse() {
        DeadLetter letter = letter();
        org.mockito.Mockito.when(mapper.selectById(7L)).thenReturn(letter);
        org.mockito.Mockito.when(store.restoreByEventId("e-7", 8)).thenReturn(1);
        org.mockito.Mockito.when(mapper.markReplayed(org.mockito.ArgumentMatchers.eq(7L),
                org.mockito.ArgumentMatchers.any(java.time.LocalDateTime.class))).thenReturn(0);
        org.springframework.transaction.TransactionStatus status =
                mock(org.springframework.transaction.TransactionStatus.class);
        org.springframework.transaction.support.TransactionTemplate tx =
                mock(org.springframework.transaction.support.TransactionTemplate.class);
        org.mockito.Mockito.when(tx.execute(org.mockito.ArgumentMatchers.any())).thenAnswer(invocation ->
                ((org.springframework.transaction.support.TransactionCallback<?>) invocation.getArgument(0))
                        .doInTransaction(status));
        DeadLetterService service = new DeadLetterService(mapper, store, null, 8, tx);

        assertFalse(service.replay(7L));

        verify(status).setRollbackOnly();
    }

    @Test
    void concurrentDuplicateInsertIsTreatedAsAlreadyReplayed() {
        DeadLetter letter = letter();
        letter.setEventId("7");
        letter.setAggregateId(42L);
        org.mockito.Mockito.when(mapper.selectById(7L)).thenReturn(letter);
        org.mockito.Mockito.when(store.restoreByEventId("7", 8)).thenReturn(0);
        org.mockito.Mockito.when(store.insert(org.mockito.ArgumentMatchers.anyCollection()))
                .thenThrow(new org.springframework.dao.DuplicateKeyException("uk_event_id"));
        org.springframework.transaction.support.TransactionTemplate tx =
                mock(org.springframework.transaction.support.TransactionTemplate.class);
        org.mockito.Mockito.when(tx.execute(org.mockito.ArgumentMatchers.any())).thenAnswer(invocation ->
                ((org.springframework.transaction.support.TransactionCallback<?>) invocation.getArgument(0))
                        .doInTransaction(mock(org.springframework.transaction.TransactionStatus.class)));
        DeadLetterService service = new DeadLetterService(mapper, store, null, 8, tx);

        assertFalse(service.replay(7L));
    }

    private static DeadLetter letter() {
        DeadLetter letter = new DeadLetter();
        letter.setId(7L);
        letter.setEventId("e-7");
        letter.setDomain("property");
        letter.setReplayStatus(0);
        return letter;
    }
}
