package com.datasync.starter.delivery;

import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.entity.DeadLetter;
import com.datasync.starter.entity.OutboxEntry;
import com.datasync.starter.outbox.RetryMark;
import com.datasync.starter.outbox.WakeupSignal;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.redisson.api.RedissonClient;

import java.util.Collection;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 验证 RelayWorker 的行为。
 * @author yuan686
 */
class RelayWorkerTest {

    private final RelayStateService state = mock(RelayStateService.class);
    private final MessageDispatcher dispatcher = mock(MessageDispatcher.class);
    private final DeliveryMetrics metrics = mock(DeliveryMetrics.class);
    private final RedissonClient redisson = mock(RedissonClient.class);

    private RelayWorker worker(int maxAttempts) {
        SyncProperties.Publisher config = new SyncProperties.Publisher();
        config.setBatchSize(10);
        config.setMaxAttempts(maxAttempts);
        return new RelayWorker("property", Set.of(3), config, redisson, state, dispatcher, metrics,
                new WakeupSignal(), new BackoffPolicy(1000, 30000, 0, () -> 0), shard -> "bus:relay:" + shard);
    }

    @Test
    void routesSentRetryableAndFatalToDifferentStateUpdates() {
        OutboxEntry sent = row(1L, 0);
        OutboxEntry retry = row(2L, 0);
        OutboxEntry fatal = row(3L, 0);
        when(state.claim("property", 3, 10, 45000)).thenReturn(List.of(sent, retry, fatal));
        when(state.renewLease(any(), eq("tok"), eq(45000L))).thenReturn(3);
        when(dispatcher.send(any(), any())).thenReturn(new MessageDispatcher.SendOutcome(
                List.of(1L),
                List.of(new MessageDispatcher.Failure(retry, "TimeoutException")),
                List.of(new MessageDispatcher.Failure(fatal, "RecordTooLargeException"))));

        assertTrue(worker(5).runOnce(3));

        verify(state).markSent(List.of(1L), "tok");
        @SuppressWarnings("unchecked")
        ArgumentCaptor<Collection<RetryMark>> retries = ArgumentCaptor.forClass(Collection.class);
        verify(state).markRetry(retries.capture(), eq("tok"), any());
        assertEquals(1, retries.getValue().size());
        assertTrue(retries.getValue().iterator().next().delayMs() > 0);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Collection<DeadLetter>> letters = ArgumentCaptor.forClass(Collection.class);
        verify(state).markDead(letters.capture(), anyCollection(), eq("tok"), any());
        assertEquals(1, letters.getValue().size());
        assertEquals("3", letters.getValue().iterator().next().getEventId());
        verify(metrics).dead(1);
    }

    @Test
    void retryOverMaxAttemptsBecomesDeadLetterKeepingEventId() {
        OutboxEntry poison = row(7L, 10);
        when(state.claim("property", 3, 10, 45000)).thenReturn(List.of(poison));
        when(state.renewLease(any(), eq("tok"), eq(45000L))).thenReturn(1);
        when(dispatcher.send(any(), any())).thenReturn(new MessageDispatcher.SendOutcome(
                List.of(), List.of(new MessageDispatcher.Failure(poison, "TimeoutException")), List.of()));

        worker(10).runOnce(3);

        @SuppressWarnings("unchecked")
        ArgumentCaptor<Collection<DeadLetter>> letters = ArgumentCaptor.forClass(Collection.class);
        verify(state).markDead(letters.capture(), anyCollection(), eq("tok"), any());
        assertEquals("7", letters.getValue().iterator().next().getEventId());
        verify(state, org.mockito.Mockito.never()).markRetry(anyCollection(), any(), any());
    }

    @Test
    void emptyClaimDoesNothing() {
        when(state.claim("property", 3, 10, 45000)).thenReturn(List.of());
        worker(5).runOnce(3);
        verify(dispatcher, org.mockito.Mockito.never()).send(any(), any());
    }

    private static OutboxEntry row(long id, int attempts) {
        OutboxEntry row = new OutboxEntry();
        row.setId(id);
        row.setEventId(String.valueOf(id));
        row.setTenantId(1L);
        row.setAggregateId(10000L + id);
        row.setAggregateVersion(1L);
        row.setOp("UPDATE");
        row.setSource("CHANGE");
        row.setPayloadJson("{\"id\":10086}");
        row.setSchemaVersion(2);
        row.setAttempts(attempts);
        row.setClaimToken("tok");
        return row;
    }
}
