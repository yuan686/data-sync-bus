package com.datasync.starter.delivery;

import com.datasync.starter.entity.OutboxEntry;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 验证 MessageDispatcher 的行为。
 * @author yuan686
 */
class MessageDispatcherTest {

    private final Producer<String, String> producer = mock(Producer.class);
    private final EnvelopeFactory factory = new EnvelopeFactory("property", "property-service", ZoneId.of("Asia/Shanghai"));

    @Test
    void successfulSendIsClassifiedAsSent() {
        MessageDispatcher dispatcher = new MessageDispatcher(producer, "bus.v1.property", factory, 204800);
        when(producer.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(mock(RecordMetadata.class)));

        MessageDispatcher.SendOutcome outcome = dispatcher.send(List.of(row(1L)));

        assertEquals(List.of(1L), outcome.sent());
        assertTrue(outcome.retryable().isEmpty());
        assertTrue(outcome.fatal().isEmpty());
        verify(producer).flush();
    }

    @Test
    void timeoutIsRetryableAndTooLargeIsFatal() {
        MessageDispatcher dispatcher = new MessageDispatcher(producer, "topic", factory, 204800);
        CompletableFuture<RecordMetadata> timeout = new CompletableFuture<>();
        timeout.completeExceptionally(new TimeoutException("broker busy"));
        CompletableFuture<RecordMetadata> tooLarge = new CompletableFuture<>();
        tooLarge.completeExceptionally(new RecordTooLargeException("oversize"));
        when(producer.send(any(ProducerRecord.class))).thenReturn(timeout, tooLarge);

        MessageDispatcher.SendOutcome outcome = dispatcher.send(List.of(row(1L), row(2L)));

        assertEquals(1, outcome.retryable().size());
        assertEquals(1L, outcome.retryable().get(0).row().getId());
        assertEquals(1, outcome.fatal().size());
        assertEquals(2L, outcome.fatal().get(0).row().getId());
    }

    @Test
    void oversizePayloadIsFatalBeforeSend() {
        MessageDispatcher dispatcher = new MessageDispatcher(producer, "topic", factory, 1);
        MessageDispatcher.SendOutcome outcome = dispatcher.send(List.of(row(9L)));
        assertEquals(1, outcome.fatal().size());
        assertTrue(outcome.retryable().isEmpty());
        verify(producer, never()).send(any(ProducerRecord.class));
    }

    @Test
    void unknownTopicIsFatalNotRetryable() {
        MessageDispatcher dispatcher = new MessageDispatcher(producer, "topic", factory, 204800);
        CompletableFuture<RecordMetadata> unknown = new CompletableFuture<>();
        unknown.completeExceptionally(new org.apache.kafka.common.errors.UnknownTopicOrPartitionException("missing"));
        when(producer.send(any(ProducerRecord.class))).thenReturn(unknown);

        MessageDispatcher.SendOutcome outcome = dispatcher.send(List.of(row(5L)));

        assertTrue(outcome.retryable().isEmpty());
        assertEquals(1, outcome.fatal().size());
        assertEquals(5L, outcome.fatal().get(0).row().getId());
    }

    private static OutboxEntry row(long id) {
        OutboxEntry row = new OutboxEntry();
        row.setId(id);
        row.setEventId(String.valueOf(id));
        row.setTenantId(1L);
        row.setAggregateId(10000L + id);
        row.setAggregateVersion(1L);
        row.setOp("UPDATE");
        row.setSource("CHANGE");
        row.setPayloadJson("{\"id\":10086,\"name\":\"示例\"}");
        row.setSchemaVersion(2);
        row.setCreatedTime(LocalDateTime.now());
        return row;
    }
}
