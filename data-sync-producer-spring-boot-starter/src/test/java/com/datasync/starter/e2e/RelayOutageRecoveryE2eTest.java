package com.datasync.starter.e2e;

import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.delivery.BackoffPolicy;
import com.datasync.starter.delivery.DeliveryMetrics;
import com.datasync.starter.delivery.EnvelopeFactory;
import com.datasync.starter.delivery.MessageDispatcher;
import com.datasync.starter.delivery.RelayStateService;
import com.datasync.starter.delivery.RelayWorker;
import com.datasync.starter.entity.OutboxEntry;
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
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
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
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.IntFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Kafka 宕机/网络抖动的消息安全端到端：
 * 第一阶段发送通道断开（Producer 每次 send 同步抛连接超时），relay 反复领取失败进入退避重试，
 * 验证零丢失、零死信、无 INFLIGHT 残留；第二阶段恢复真 Kafka，
 * 验证全部事件恰好投递一次且同聚合按序。
 *
 * <p>需要本机 Kafka（127.0.0.1:9092）、Redis（127.0.0.1:6379）与 MySQL 测试库。</p>
 *
 * @author yuan686
 */
class RelayOutageRecoveryE2eTest {

    private static final String BOOTSTRAP = "127.0.0.1:9092";
    private static final String REDIS = "redis://127.0.0.1:6379";
    private static final int AGGREGATES = 200;
    private static final int VERSIONS_PER_AGGREGATE = 4;
    private static final int TOTAL = AGGREGATES * VERSIONS_PER_AGGREGATE;

    private final DataSource dataSource = TestBusStores.producerDataSource();
    private final JdbcTemplate jdbc = new JdbcTemplate(dataSource);
    private final String domain = "e2e-outage";
    private final String topic = "dsb.e2e.outage." + UUID.randomUUID().toString().substring(0, 8);

    private SqlSessionTemplate template;
    private RedissonClient redisson;
    private final List<KafkaProducer<String, String>> producers = new ArrayList<>();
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
        Config config = new Config();
        config.useSingleServer().setAddress(REDIS);
        redisson = Redisson.create(config);
    }

    @AfterEach
    void tearDown() {
        workers.forEach(RelayWorker::stop);
        redisson.shutdown();
        producers.forEach(p -> p.close(Duration.ofSeconds(5)));
    }

    @Test
    void kafkaOutageKeepsRowsSafeAndRecoveryDeliversExactlyOnce() throws Exception {
        insertOutboxRows();

        // 第一阶段：发送通道断开，每次 send 同步抛连接超时，relay 反复领取失败进入退避重试
        SyncProperties.Publisher config = outageConfig();
        RelayWorker worker = worker(config, failingProducer());
        worker.start();

        // 等待聚合队头行至少经历两轮“领取-失败-退避”，验证反复重试且不丢失
        long deadline = System.currentTimeMillis() + 60_000;
        Integer headAttempts;
        do {
            Thread.sleep(500);
            headAttempts = jdbc.queryForObject(
                    "SELECT COALESCE(MIN(attempts), 0) FROM bus_outbox WHERE is_deleted = 0 "
                            + "AND aggregate_version = 1", Integer.class);
        } while ((headAttempts == null || headAttempts < 2) && System.currentTimeMillis() < deadline);
        worker.stop();

        // 让短暂 INFLIGHT 的行租约到期后回收，再断言状态面
        Thread.sleep(config.getLeaseMs() + 1_000);
        state().sweepExpiredLeases(domain);

        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM bus_outbox WHERE is_deleted = 0", Integer.class))
                .as("故障期间消息不得丢失").isEqualTo(TOTAL);
        assertThat(headAttempts).as("聚合队头行至少经历两轮失败重试").isGreaterThanOrEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM bus_outbox WHERE status = 1", Integer.class))
                .as("故障期间不得有行被标记 SENT").isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM bus_outbox WHERE status = 3", Integer.class))
                .as("可重试的网络失败不得进入死信").isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM bus_outbox WHERE status = 4", Integer.class))
                .as("停止后不应有 INFLIGHT 残留").isZero();

        // 第二阶段：Kafka 恢复，同一批行继续投递并恰好一次收敛
        RelayWorker recoveryWorker = worker(recoveryConfig(), reachableProducer());
        recoveryWorker.start();
        waitForDrain();
        recoveryWorker.stop();

        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_outbox WHERE status = 1 AND is_deleted = 1", Integer.class))
                .as("恢复后全部行应 SENT").isEqualTo(TOTAL);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM bus_outbox WHERE status = 3", Integer.class))
                .as("恢复后不应产生死信").isZero();

        Map<String, List<Long>> versionsByAggregate = consumeAll();
        assertThat(versionsByAggregate).as("每个聚合的 4 个版本都应到达").hasSize(AGGREGATES);
        for (Map.Entry<String, List<Long>> entry : versionsByAggregate.entrySet()) {
            assertThat(entry.getValue()).as("聚合 " + entry.getKey() + " 应按序且恰好一次")
                    .containsExactly(1L, 2L, 3L, 4L);
        }
    }

    private RelayStateService state() {
        OutboxStore outboxStore = template.getMapper(OutboxMapper.class);
        return new RelayStateService(outboxStore, template.getMapper(DeadLetterMapper.class),
                new SnowflakeIdGenerator(1), TestBusStores.transactionTemplate(dataSource));
    }

    /** 宽裕重试预算：故障阶段反复失败也不进死信；短租约便于停止后快速结算。 */
    private SyncProperties.Publisher outageConfig() {
        SyncProperties.Publisher config = new SyncProperties.Publisher();
        config.setBatchSize(500);
        config.setScanIntervalMs(200);
        config.setMaxAttempts(50);
        config.setLeaseMs(3_000);
        return config;
    }

    private SyncProperties.Publisher recoveryConfig() {
        SyncProperties.Publisher config = outageConfig();
        config.setLeaseMs(45_000);
        return config;
    }

    private RelayWorker worker(SyncProperties.Publisher config, Producer<String, String> producer) {
        MessageDispatcher dispatcher = new MessageDispatcher(producer, topic,
                new EnvelopeFactory(domain, "e2e-outage-producer", java.time.ZoneId.of("Asia/Shanghai")),
                200 * 1024);
        RelayWorker worker = new RelayWorker(domain, Set.of(0, 1, 2, 3), config, redisson, state(), dispatcher,
                null, new DeliveryMetrics(null, "bus", domain), new WakeupSignal(),
                new BackoffPolicy(100, 500, 0), shard -> "dsb-e2e:outage:lock:" + shard);
        workers.add(worker);
        return worker;
    }

    /** 断网 Producer：每次 send 同步抛 Kafka 连接超时，不产生任何真实记录。 */
    @SuppressWarnings("unchecked")
    private Producer<String, String> failingProducer() {
        Producer<String, String> producer = mock(Producer.class);
        when(producer.send(any(ProducerRecord.class))).thenThrow(
                new org.apache.kafka.common.errors.TimeoutException("模拟 Kafka 连接超时"));
        return producer;
    }

    private KafkaProducer<String, String> reachableProducer() {
        KafkaProducer<String, String> producer = new KafkaProducer<>(baseProducerProps(BOOTSTRAP));
        producers.add(producer);
        return producer;
    }

    private Properties baseProducerProps(String bootstrap) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5_000);
        return props;
    }

    private void insertOutboxRows() {
        SnowflakeIdGenerator idGen = new SnowflakeIdGenerator(1);
        OutboxMapper mapper = template.getMapper(OutboxMapper.class);
        List<OutboxEntry> batch = new ArrayList<>(500);
        for (long aggregateId = 1; aggregateId <= AGGREGATES; aggregateId++) {
            for (long version = 1; version <= VERSIONS_PER_AGGREGATE; version++) {
                OutboxEntry row = new OutboxEntry();
                row.setId(idGen.nextId());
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
                batch.add(row);
                if (batch.size() == 500) {
                    mapper.insert(batch);
                    batch.clear();
                }
            }
        }
        if (!batch.isEmpty()) {
            mapper.insert(batch);
        }
    }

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
        throw new AssertionError("120 秒内未完成恢复后的全部投递");
    }

    /** 用独立消费组拉全量消息，按聚合聚合版本；额外静默窗口保证不漏多收。 */
    private Map<String, List<Long>> consumeAll() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        props.put(ConsumerConfig.GROUP_ID_CONFIG,
                "dsb-e2e-outage-verify-" + UUID.randomUUID().toString().substring(0, 8));
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        Map<String, List<Long>> versions = new ConcurrentHashMap<>();
        AtomicLong received = new AtomicLong();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long deadline = System.currentTimeMillis() + 60_000;
            long quietSince = 0;
            while (System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(300));
                if (!records.isEmpty()) {
                    quietSince = 0;
                } else if (quietSince == 0) {
                    quietSince = System.currentTimeMillis();
                }
                records.forEach(record -> {
                    com.datasync.common.envelope.MessageEnvelope<Map> envelope =
                            com.datasync.common.envelope.EnvelopeCodec.read(record.value(), Map.class);
                    versions.computeIfAbsent(envelope.getAggregateId(),
                                    key -> java.util.Collections.synchronizedList(new ArrayList<>()))
                            .add(envelope.getAggregateVersion());
                    received.incrementAndGet();
                });
                if (received.get() >= TOTAL && quietSince > 0
                        && System.currentTimeMillis() - quietSince > 2_000) {
                    break;
                }
            }
        }
        assertThat(received.get()).as("主题上不应有多余或缺失记录").isEqualTo(TOTAL);
        return versions;
    }
}
