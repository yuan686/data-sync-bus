package com.datasync.starter.e2e;

import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.delivery.BackoffPolicy;
import com.datasync.starter.delivery.DeliveryMetrics;
import com.datasync.starter.delivery.EnvelopeFactory;
import com.datasync.starter.delivery.MessageDispatcher;
import com.datasync.starter.delivery.RelayStateService;
import com.datasync.starter.delivery.RelayWorker;
import com.datasync.starter.mapper.DeadLetterMapper;
import com.datasync.starter.mapper.OutboxMapper;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.outbox.WakeupSignal;
import com.datasync.starter.support.SnowflakeIdGenerator;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mybatis.spring.SqlSessionTemplate;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntFunction;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 真 Kafka + 真 Redis + 本机 MySQL 的 relay 并发端到端：
 * 两个 RelayWorker 实例通过 Redisson 分片锁竞争同一批分片，验证全部事件恰好投递一次、
 * 同聚合版本在 Kafka 分区内按序到达、outbox 全部 SENT 且无死信。
 *
 * <p>需要本机 Kafka（127.0.0.1:9092）、Redis（127.0.0.1:6379）与 MySQL 测试库。</p>
 *
 * @author yuan686
 */
class RelayKafkaConcurrencyE2eTest {

    private static final String BOOTSTRAP = "127.0.0.1:9092";
    private static final String REDIS = "redis://127.0.0.1:6379";
    private static final int AGGREGATES = 500;
    private static final int VERSIONS_PER_AGGREGATE = 4;
    private static final int TOTAL = AGGREGATES * VERSIONS_PER_AGGREGATE;

    private final DataSource dataSource = TestBusStores.producerDataSource();
    private final JdbcTemplate jdbc = new JdbcTemplate(dataSource);
    private final String domain = "e2e-relay";
    private final String topic = "dsb.e2e.relay." + UUID.randomUUID().toString().substring(0, 8);

    private SqlSessionTemplate template;
    private RedissonClient redisson;
    private KafkaProducer<String, String> producer;
    private final List<RelayWorker> workers = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        template = TestBusStores.template(dataSource);
        jdbc.execute("TRUNCATE TABLE bus_outbox");
        jdbc.execute("TRUNCATE TABLE bus_dead_letter");
        try (AdminClient admin = AdminClient.create(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP))) {
            admin.createTopics(List.of(new NewTopic(topic, 4, (short) 1))).all().get();
        }
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        producer = new KafkaProducer<>(producerProps);

        Config config = new Config();
        config.useSingleServer().setAddress(REDIS);
        redisson = Redisson.create(config);
    }

    @AfterEach
    void tearDown() {
        workers.forEach(RelayWorker::stop);
        if (redisson != null) {
            redisson.shutdown();
        }
        if (producer != null) {
            producer.close(Duration.ofSeconds(5));
        }
    }

    @Test
    void twoRelayInstancesCompeteAndDeliverEveryEventOnceInAggregateOrder() throws Exception {
        insertOutboxRows();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM bus_outbox", Integer.class)).isEqualTo(TOTAL);

        OutboxStore outboxStore = template.getMapper(OutboxMapper.class);
        DeadLetterMapper deadLetterMapper = template.getMapper(DeadLetterMapper.class);
        RelayStateService state = new RelayStateService(outboxStore, deadLetterMapper,
                new SnowflakeIdGenerator(1), TestBusStores.transactionTemplate(dataSource));
        MessageDispatcher dispatcher = new MessageDispatcher(producer, topic,
                new EnvelopeFactory(domain, "e2e-producer", java.time.ZoneId.of("Asia/Shanghai")), 200 * 1024);
        SyncProperties.Publisher config = new SyncProperties.Publisher();
        config.setBatchSize(250);
        config.setScanIntervalMs(200);
        WakeupSignal wakeup = new WakeupSignal();
        IntFunction<String> lockKey = shard -> "dsb-e2e:relay:lock:" + domain + ":" + shard;

        // 两个实例竞争同一组分片：Redisson 锁保证任一分片同时只有一个实例处理
        for (int i = 0; i < 2; i++) {
            RelayWorker worker = new RelayWorker(domain, Set.of(0, 1, 2, 3), config, redisson, state, dispatcher,
                    null, new DeliveryMetrics(null, "bus", domain), wakeup,
                    new BackoffPolicy(100, 500, 0), lockKey);
            worker.start();
            workers.add(worker);
        }

        waitForDrain();
        workers.forEach(RelayWorker::stop);
        producer.flush();

        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_outbox WHERE status = 1", Integer.class))
                .as("全部 outbox 行应为 SENT")
                .isEqualTo(TOTAL);
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_outbox WHERE status = 3", Integer.class)).as("不应有死信").isZero();

        Map<String, List<Long>> versionsByAggregate = consumeAll();
        assertThat(versionsByAggregate).as("每个聚合的 4 个版本都应到达").hasSize(AGGREGATES);
        for (Map.Entry<String, List<Long>> entry : versionsByAggregate.entrySet()) {
            assertThat(entry.getValue()).as("聚合 " + entry.getKey() + " 版本应按序且各一次")
                    .containsExactly(1L, 2L, 3L, 4L);
        }
    }

    /** 插入 500 聚合 × 4 版本；同聚合版本依次入队，shard = floorMod(aggregateId, 4)。 */
    private void insertOutboxRows() {
        SnowflakeIdGenerator ids = new SnowflakeIdGenerator(1);
        List<com.datasync.starter.entity.OutboxEntry> rows = new ArrayList<>(TOTAL);
        for (long aggregateId = 1; aggregateId <= AGGREGATES; aggregateId++) {
            for (long version = 1; version <= VERSIONS_PER_AGGREGATE; version++) {
                com.datasync.starter.entity.OutboxEntry row = new com.datasync.starter.entity.OutboxEntry();
                row.setId(ids.nextId());
                row.setEventId(UUID.randomUUID().toString());
                row.setTenantId(1L);
                row.setDomain(domain);
                row.setAggregateId(aggregateId);
                row.setAggregateVersion(version);
                row.setShard((int) Math.floorMod(aggregateId, 4));
                row.setOp("UPDATE");
                row.setSource("CHANGE");
                row.setPayloadJson("{\"aggregateId\":" + aggregateId + ",\"version\":" + version + "}");
                row.setSchemaVersion(2);
                rows.add(row);
            }
        }
        List<com.datasync.starter.entity.OutboxEntry> batch = new ArrayList<>(500);
        for (com.datasync.starter.entity.OutboxEntry row : rows) {
            batch.add(row);
            if (batch.size() == 500) {
                template.getMapper(OutboxMapper.class).insert(batch);
                batch.clear();
            }
        }
        if (!batch.isEmpty()) {
            template.getMapper(OutboxMapper.class).insert(batch);
        }
    }

    /** 轮询直至 outbox 无未完成行；超时判定失败。 */
    private void waitForDrain() throws InterruptedException {
        long deadline = System.currentTimeMillis() + 120_000;
        while (System.currentTimeMillis() < deadline) {
            Integer pending = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM bus_outbox WHERE status IN (0, 4, 5) AND is_deleted = 0", Integer.class);
            if (pending != null && pending == 0) {
                return;
            }
            Thread.sleep(200);
        }
        throw new AssertionError("120 秒内未完成全部投递");
    }

    /** 用独立消费组拉全量消息，按聚合聚合版本。 */
    private Map<String, List<Long>> consumeAll() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "dsb-e2e-verify-" + UUID.randomUUID().toString().substring(0, 8));
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        Map<String, List<Long>> versions = new ConcurrentHashMap<>();
        AtomicLong received = new AtomicLong();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 60_000;
            while (received.get() < TOTAL && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                records.forEach(record -> {
                    com.datasync.common.envelope.MessageEnvelope<Map> envelope =
                            com.datasync.common.envelope.EnvelopeCodec.read(record.value(), Map.class);
                    List<Long> list = versions.computeIfAbsent(envelope.getAggregateId(),
                            key -> java.util.Collections.synchronizedList(new ArrayList<>()));
                    list.add(envelope.getAggregateVersion());
                    received.incrementAndGet();
                });
            }
        }
        return versions;
    }
}
