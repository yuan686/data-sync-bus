package com.datasync.consumer.runtime;

import com.datasync.common.envelope.EnvelopeCodec;
import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.envelope.Operation;
import com.datasync.consumer.change.Change;
import com.datasync.consumer.change.ChangeWriter;
import com.datasync.consumer.change.ConsumeLogCallback;
import com.datasync.consumer.change.ConsumedBatch;
import com.datasync.consumer.change.ConsumedMessage;
import com.datasync.consumer.monitoring.SyncStatus;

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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证 ConsumerWorker 的重试、暂停、恢复和回调行为。
 *
 * @author yuan686
 */
class ConsumerWorkerTest {

    private static final TopicPartition TP = new TopicPartition("bus.v1.property", 0);

    private final ReplayingConsumer consumer = new ReplayingConsumer();
    private final List<Long> written = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger writeAttempts = new AtomicInteger();
    private final AtomicInteger failuresRemaining = new AtomicInteger();
    private final SyncStatus status = new SyncStatus();
    private ConsumeLogCallback callback = message -> { };
    private ConsumerWorker worker;
    private int maxAttempts = 8;

    @AfterEach
    void stop() {
        if (worker != null) {
            worker.stop();
        }
    }

    @Test
    void unparseableMessagePausesWithoutCommittingOrWritingOtherRecords() throws Exception {
        start(id -> false, List.of(message(1), "not-json", message(3)));

        awaitSuspended(maxAttempts);

        assertNull(committed());
        assertTrue(written.isEmpty());
        assertEquals(maxAttempts, status.getConsecutiveFailures());
    }

    @Test
    void exhaustedRetriesPauseInsteadOfSkippingThePoisonRecord() throws Exception {
        maxAttempts = 3;
        List<Long> notified = Collections.synchronizedList(new ArrayList<>());
        callback = message -> notified.add(message.change().getId());
        start(id -> id == 2, List.of(message(1), message(2), message(3)));

        awaitSuspended(3);

        assertEquals(3, writeAttempts.get(), "maxAttempts 应恰好决定批处理尝试次数");
        assertNull(committed(), "失败批次不能提交任何位点");
        assertTrue(written.isEmpty());
        assertTrue(notified.isEmpty(), "未成功写入的消息不能进入成功回调");
    }

    @Test
    void changingBackoffCapDoesNotChangeAttemptCount() throws Exception {
        maxAttempts = 3;
        start(id -> true, List.of(message(1)), Duration.ofMillis(5));
        awaitSuspended(3);
        assertEquals(3, writeAttempts.get());
        assertNull(committed());
    }

    @Test
    void transientBatchFailureIsRetriedAndCallbackRunsOnceForCommittedBatch() throws Exception {
        maxAttempts = 3;
        failuresRemaining.set(2);
        List<Long> notified = Collections.synchronizedList(new ArrayList<>());
        callback = message -> notified.add(message.change().getId());
        start(id -> false, List.of(message(1), message(2)));

        awaitCommitted(2);

        assertEquals(3, writeAttempts.get());
        assertEquals(List.of(1L, 2L), written);
        assertEquals(List.of(1L, 2L), notified);
        assertFalse(status.isSuspended());
    }

    @Test
    void suspendedConsumerResumesFromRetainedOffsetAfterCauseIsFixed() throws Exception {
        maxAttempts = 2;
        AtomicBoolean failing = new AtomicBoolean(true);
        start(id -> failing.get(), List.of(message(1), message(2)));
        awaitSuspended(2);
        assertNull(committed());
        assertTrue(written.isEmpty());

        failing.set(false);
        assertTrue(worker.requestResume());
        awaitCommitted(2);

        assertEquals(List.of(1L, 2L), written);
        assertFalse(status.isSuspended());
        assertEquals(0, status.getConsecutiveFailures());
        assertFalse(worker.requestResume(), "运行中的消费者没有待恢复的暂停状态");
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
        start(id -> false, List.of(), false);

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
        start(rejected, messages, Duration.ofMillis(5));
    }

    private void start(Predicate<Long> rejected, List<String> messages, Duration backoff) {
        start(rejected, messages, true, backoff);
    }

    private void start(Predicate<Long> rejected, List<String> messages, boolean topicReady) {
        start(rejected, messages, topicReady, Duration.ofMillis(5));
    }

    private void start(Predicate<Long> rejected, List<String> messages, boolean topicReady, Duration backoff) {
        if (topicReady) {
            consumer.updatePartitions(TP.topic(), List.of(new PartitionInfo(TP.topic(), 0, Node.noNode(), null, null)));
            consumer.updateBeginningOffsets(Map.of(TP, 0L));
            consumer.updateEndOffsets(Map.of(TP, (long) messages.size()));
            consumer.prime(TP, messages);
            consumer.schedulePollTask(() -> {
                consumer.rebalance(List.of(TP));
                consumer.replayAll(TP, 0);
            });
        }
        ConsumerProperties properties = new ConsumerProperties();
        properties.setTopic(TP.topic());
        properties.setGroupId("group-1");
        properties.setMaxAttempts(maxAttempts);
        properties.setRetryBackoffMax(backoff);
        properties.setPollTimeout(Duration.ofMillis(5));
        ChangeWriter<Change<Map>> writer = changes -> {
            writeAttempts.incrementAndGet();
            int remaining = failuresRemaining.getAndUpdate(value -> value > 0 ? value - 1 : 0);
            if (remaining > 0 || changes.stream().anyMatch(change -> rejected.test(change.getId()))) {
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
            OffsetAndMetadata committed = committed();
            if (committed != null && committed.offset() == offset) {
                return;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("位点未提交到 " + offset);
    }

    private void awaitSuspended(int failures) throws InterruptedException {
        long deadline = System.currentTimeMillis() + 5000;
        while (System.currentTimeMillis() < deadline) {
            if (status.isSuspended() && status.getConsecutiveFailures() == failures) {
                return;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("消费者未进入预期暂停状态，当前失败次数=" + status.getConsecutiveFailures());
    }

    private OffsetAndMetadata committed() {
        return consumer.committed(Set.of(TP)).get(TP);
    }

    private static String message(long id) {
        return EnvelopeCodec.write(MessageEnvelope.<Map<String, Object>>builder()
                .eventId("e-" + id).domain("property").schemaVersion(2).tenantId(1L)
                .aggregateId(String.valueOf(id)).aggregateVersion(1).op(Operation.UPDATE)
                .payload(Map.of("id", id)).build());
    }

    /** MockConsumer 不模拟回退后重投；seek 时按分区原始记录重新放入，以验证真实重试路径。 */
    private static final class ReplayingConsumer extends MockConsumer<String, String> {

        private List<String> original = List.of();

        private ReplayingConsumer() {
            super(OffsetResetStrategy.EARLIEST);
        }

        private void prime(TopicPartition partition, List<String> messages) {
            original = List.copyOf(messages);
        }

        @Override
        public synchronized void seek(TopicPartition partition, long offset) {
            super.seek(partition, offset);
            if (partition.equals(TP)) {
                replayAll(partition, offset);
            }
        }

        private void replayAll(TopicPartition partition, long offset) {
            for (int i = (int) offset; i < original.size(); i++) {
                addRecord(record(partition, i, original.get(i)));
            }
        }

        private static ConsumerRecord<String, String> record(TopicPartition partition, long offset, String value) {
            return new ConsumerRecord<>(partition.topic(), partition.partition(), offset, "k", value);
        }
    }
}
