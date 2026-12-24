package com.datasync.consumer.internal;

import com.datasync.consumer.Change;
import com.datasync.consumer.ConsumeLogCallback;
import com.datasync.consumer.ConsumedBatch;
import com.datasync.consumer.ConsumedMessage;
import com.datasync.consumer.SyncStatus;

import com.datasync.common.EnvelopeCodec;
import com.datasync.common.MessageEnvelope;
import com.datasync.common.Operation;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证 ConsumerWorker 的行为。
 * @author yuan686
 */
class ConsumerWorkerTest {

    private static final TopicPartition TP = new TopicPartition("bus.v1.property", 0);

    private final MockConsumer<String, String> consumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
    private final List<Long> written = Collections.synchronizedList(new ArrayList<>());
    private ConsumeLogCallback callback = message -> { };
    private ConsumerWorker worker;

    @AfterEach
    void stop() {
        if (worker != null) {
            worker.stop();
        }
    }

    @Test
    void unparseableMessageIsSkippedWithoutDraggingGoodOnes() throws Exception {
        start(id -> false, List.of(message(1), "not-json", message(3)));

        awaitCommitted(3);

        assertEquals(List.of(1L, 3L), written);
    }

    @Test
    void onlyTheRejectedRecordIsSkippedAfterBackoffExhausted() throws Exception {
        List<Long> notified = Collections.synchronizedList(new ArrayList<>());
        callback = message -> notified.add(message.change().getId());
        start(id -> id == 2, List.of(message(1), message(2), message(3)));

        awaitCommitted(3);

        assertEquals(List.of(1L, 3L), written);
        assertEquals(List.of(1L, 3L), notified);
    }

    @Test
    void skipsEachFailingRecordAfterBackoffExhausted() throws Exception {
        List<String> messages = LongStream.rangeClosed(1, 50).mapToObj(ConsumerWorkerTest::message).toList();
        start(id -> true, messages);

        awaitCommitted(50);

        assertTrue(written.isEmpty(), "无法写入的消息应逐条跳过，实际写入 " + written.size());
    }

    @Test
    void notifiesLogCallbackForEachWrittenMessage() throws Exception {
        List<ConsumedMessage> received = Collections.synchronizedList(new ArrayList<>());
        callback = received::add;
        start(id -> false, List.of(message(1), message(3)));

        awaitCommitted(2);

        assertEquals(2, received.size());
        assertEquals(List.of(1L, 3L), received.stream().map(item -> item.change().getId()).toList());
        assertEquals(List.of("e-1", "e-3"), received.stream().map(item -> item.change().getEventId()).toList());
        ConsumedMessage first = received.get(0);
        assertEquals(TP.topic(), first.topic());
        assertEquals(0, first.partition());
        assertEquals(0L, first.offset());
        assertEquals("k", first.key());
    }

    @Test
    void notifiesLogCallbackWithBatchCount() throws Exception {
        List<ConsumedBatch> batches = Collections.synchronizedList(new ArrayList<>());
        callback = new ConsumeLogCallback() {
            @Override
            public void onReceived(ConsumedMessage message) {
            }

            @Override
            public void onBatch(ConsumedBatch batch) {
                batches.add(batch);
            }
        };
        start(id -> false, List.of(message(1), message(2), message(3)));

        awaitCommitted(3);

        assertEquals(1, batches.size());
        assertEquals(TP.topic(), batches.get(0).topic());
        assertEquals(3, batches.get(0).count());
        assertEquals(List.of(1L, 2L, 3L), batches.get(0).ids());
    }

    @Test
    void callbackFailureDoesNotBreakConsumption() throws Exception {
        callback = message -> {
            throw new AssertionError("回调失败");
        };
        start(id -> false, List.of(message(1), message(2)));

        awaitCommitted(2);

        assertEquals(List.of(1L, 2L), written);
    }

    @Test
    void waitsForMissingTopicWithoutTreatingItAsFailure() throws Exception {
        SyncStatus status = new SyncStatus();
        start(id -> false, List.of(), status, false);

        Thread.sleep(250);
        assertEquals(0, status.getConsecutiveFailures());

        consumer.updatePartitions(TP.topic(), List.of(new PartitionInfo(TP.topic(), 0, Node.noNode(), null, null)));
        consumer.updateBeginningOffsets(Map.of(TP, 0L));
        consumer.updateEndOffsets(Map.of(TP, 1L));
        consumer.schedulePollTask(() -> {
            consumer.rebalance(List.of(TP));
            consumer.addRecord(new ConsumerRecord<>(TP.topic(), 0, 0, "k", message(1)));
        });

        awaitCommitted(1);
        assertEquals(List.of(1L), written);
        assertEquals(0, status.getConsecutiveFailures());
    }

    private void start(Predicate<Long> rejected, List<String> messages) {
        start(rejected, messages, new SyncStatus(), true);
    }

    private void start(Predicate<Long> rejected, List<String> messages, SyncStatus status, boolean topicReady) {
        if (topicReady) {
            consumer.updatePartitions(TP.topic(), List.of(new PartitionInfo(TP.topic(), 0, Node.noNode(), null, null)));
            consumer.updateBeginningOffsets(Map.of(TP, 0L));
            consumer.updateEndOffsets(Map.of(TP, (long) messages.size()));
            consumer.schedulePollTask(() -> {
                consumer.rebalance(List.of(TP));
                for (int i = 0; i < messages.size(); i++) {
                    consumer.addRecord(new ConsumerRecord<>(TP.topic(), 0, i, "k", messages.get(i)));
                }
            });
        }
        ConsumerProperties properties = new ConsumerProperties();
        properties.setTopic(TP.topic());
        properties.setGroupId("group-1");
        properties.setRetryBackoffMax(Duration.ofMillis(5));
        properties.setPollTimeout(Duration.ofMillis(5));
        ChangeWriter<Change<Map>> writer = changes -> {
            if (changes.stream().anyMatch(change -> rejected.test(change.getId()))) {
                throw new IllegalStateException("写入失败");
            }
            changes.forEach(change -> written.add(change.getId()));
        };
        worker = new ConsumerWorker(properties, "测试同步", () -> consumer,
                json -> Change.of(EnvelopeCodec.read(json, Map.class), Map::of, payload -> 0),
                writer, status, null, callback);
        worker.start();
    }

    private void awaitCommitted(long offset) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            OffsetAndMetadata committed = consumer.committed(Set.of(TP)).get(TP);
            if (committed != null && committed.offset() == offset) {
                return;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("位点未提交到 " + offset);
    }

    private static String message(long id) {
        return EnvelopeCodec.write(MessageEnvelope.<Map<String, Object>>builder()
                .eventId("e-" + id).domain("property").schemaVersion(2).tenantId(1L)
                .aggregateId(String.valueOf(id)).aggregateVersion(1).op(Operation.UPDATE)
                .payload(Map.of("id", id)).build());
    }
}
