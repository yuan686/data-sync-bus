package com.datasync.consumer;

import com.datasync.common.DomainKey;
import com.datasync.common.EnvelopeCodec;
import com.datasync.common.MessageEnvelope;
import com.datasync.common.Operation;
import com.datasync.consumer.internal.ConsumerFactory;
import com.datasync.consumer.internal.ConsumerProperties;
import com.datasync.consumer.internal.ConsumerWorker;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 真实 Kafka 示例：写入持续失败时保留位点并暂停，修复后通过公开入口恢复。
 *
 * <p>需要本机 Kafka（默认 {@code 127.0.0.1:9092}），可用系统属性或环境变量
 * {@code DSB_TEST_KAFKA_BOOTSTRAP_SERVERS} 覆盖。测试使用独立 topic 和消费组；不删除 topic，
 * 避免在共享测试 Kafka（尤其 Windows）上触发布局目录清理竞争。</p>
 */
class ConsumerRetryResumeKafkaExampleTest {

    private static final DomainKey<Map> DOMAIN = DomainKey.of("example-order", Map.class);
    private static final String BOOTSTRAP = setting("DSB_TEST_KAFKA_BOOTSTRAP_SERVERS", "dsb.test.kafka.bootstrap.servers",
            "127.0.0.1:9092");

    @Test
    void failedBatchPausesWithUncommittedOffsetAndResumesAfterCauseIsFixed() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        String topic = "dsb.example.consumer.pause-resume." + suffix;
        String group = "dsb-example-pause-resume-" + suffix;
        TopicPartition partition = new TopicPartition(topic, 0);
        createTopic(topic);
        produce(topic, event("example-event-1"));

        ConsumerProperties properties = new ConsumerProperties();
        properties.setDomain(DOMAIN.name());
        properties.setTopic(topic);
        properties.setGroupId(group);
        properties.setBootstrapServers(BOOTSTRAP);
        properties.setAutoOffsetReset("earliest");
        properties.setMaxAttempts(2);
        properties.setRetryBackoffMax(Duration.ofMillis(100));
        properties.setPollTimeout(Duration.ofMillis(100));

        List<Long> applied = Collections.synchronizedList(new ArrayList<>());
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var failWrites = new java.util.concurrent.atomic.AtomicBoolean(true);
        SyncStatus status = new SyncStatus();
        ConsumerWorker worker = new ConsumerWorker(properties, "示例数据同步", ConsumerFactory.factory(properties),
                json -> Change.of(EnvelopeCodec.read(json, Map.class), Map::of, payload -> 0),
                changes -> {
                    attempts.incrementAndGet();
                    if (failWrites.get()) {
                        throw new IllegalStateException("示例：下游暂时不可用");
                    }
                    changes.forEach(change -> applied.add(change.getId()));
                }, status, null, null);
        DataSyncConsumers consumers = new DataSyncConsumers(Map.of(DOMAIN.name(),
                new DataSyncConsumers.SyncConsumer(worker, status)));

        try {
            consumers.start();
            await("消费者应在 max-attempts 次失败后暂停", status::isSuspended, Duration.ofSeconds(30));

            assertEquals(2, attempts.get());
            assertTrue(applied.isEmpty());
            assertNull(committed(properties, partition), "暂停时不能提交越过失败消息的位点");
            assertFalse(status.isCaughtUp());

            failWrites.set(false);
            assertTrue(consumers.resume(DOMAIN), "公开恢复入口应接受暂停中的消费者");

            await("恢复后应从保留位点处理并提交", () -> applied.equals(List.of(1001L))
                    && committed(properties, partition) != null
                    && committed(properties, partition).offset() == 1L
                    && status.isCaughtUp(), Duration.ofSeconds(30));
            assertFalse(status.isSuspended());
            assertEquals(0, status.getConsecutiveFailures());
            assertEquals(3, attempts.get(), "两次失败后只应再执行一次成功尝试");
        } finally {
            consumers.stop();
        }
    }

    private static void createTopic(String topic) throws Exception {
        try (AdminClient admin = AdminClient.create(adminProperties())) {
            admin.createTopics(List.of(new NewTopic(topic, Optional.of(1), Optional.of((short) 1))))
                    .all().get(20, TimeUnit.SECONDS);
        }
    }

    private static Map<String, Object> adminProperties() {
        return Map.of("bootstrap.servers", BOOTSTRAP, "request.timeout.ms", 5000, "default.api.timeout.ms", 10000);
    }

    private static void produce(String topic, String value) throws Exception {
        Map<String, Object> config = Map.of(
                "bootstrap.servers", BOOTSTRAP,
                "key.serializer", StringSerializer.class,
                "value.serializer", StringSerializer.class,
                "acks", "all");
        try (Producer<String, String> producer = new KafkaProducer<>(config)) {
            producer.send(new ProducerRecord<>(topic, "1001", value)).get(20, TimeUnit.SECONDS);
        }
    }

    private static String event(String eventId) {
        return EnvelopeCodec.write(MessageEnvelope.<Map<String, Object>>builder()
                .eventId(eventId).domain(DOMAIN.name()).schemaVersion(2).tenantId(1L)
                .aggregateId("1001").aggregateVersion(1).op(Operation.CREATE)
                .payload(Map.of("id", 1001, "name", "示例订单")).build());
    }

    private static OffsetAndMetadata committed(ConsumerProperties properties, TopicPartition partition) {
        try (Consumer<String, String> consumer = ConsumerFactory.factory(properties).get()) {
            return consumer.committed(Set.of(partition)).get(partition);
        }
    }

    private static void await(String message, BooleanSupplier condition, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(25);
        }
        throw new AssertionError(message);
    }

    private static String setting(String env, String property, String fallback) {
        String value = System.getProperty(property);
        if (value == null || value.isBlank()) {
            value = System.getenv(env);
        }
        return value == null || value.isBlank() ? fallback : value;
    }
}
