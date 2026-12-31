package com.datasync.consumer.config;

import com.datasync.common.domain.DomainKey;
import com.datasync.common.envelope.EnvelopeCodec;
import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.envelope.Operation;
import com.datasync.consumer.LocalMysql;
import com.datasync.consumer.change.ChangeHandler;
import com.datasync.consumer.mirror.ConsumerEventLogWriter;
import com.datasync.consumer.mirror.MirrorDefinition;
import com.datasync.consumer.mirror.SnapshotLoader;
import com.datasync.consumer.runtime.DataSyncConsumers;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 用 MockConsumer 与本机专用库走通「消息 → 解析 → 写库 → 提交位点」。
 * @author yuan686
 */
class DataSyncConsumersFactoryTest {

    public static class Category {
        public Long id;
        public String name;
        public Integer isDeleted;
    }

    private static final DomainKey<Category> CATEGORY = DomainKey.of("asset-category", Category.class);
    private static final TopicPartition TP = new TopicPartition("bus.v1.asset-category", 0);

    private final DataSource dataSource = LocalMysql.openConsumer();
    private final JdbcTemplate jdbc = new JdbcTemplate(dataSource);
    private final MockConsumer<String, String> kafka = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
    private final DataSyncConsumerProperties properties = new DataSyncConsumerProperties();
    private final DataSyncConsumerProperties.Domain domain = new DataSyncConsumerProperties.Domain();
    private DataSyncConsumers consumers;

    @BeforeEach
    void prepare() {
        jdbc.execute("DROP TABLE IF EXISTS category_custom, category_mirror");
        jdbc.execute("CREATE TABLE IF NOT EXISTS category_mirror (category_id BIGINT PRIMARY KEY, tenant_id BIGINT NOT NULL,"
                + " name VARCHAR(8), is_deleted TINYINT NOT NULL, occurred_at DATETIME(3), aggregate_version BIGINT,"
                + " synced_time DATETIME(3))");
        MirrorSchemaInitializer.update(jdbc, ConsumerEventLogWriter.DEFAULT_TABLE,
                ConsumerEventLogWriter.DEFAULT_TABLE, ConsumerEventLogWriter.DDL_CLASSPATH);
        jdbc.update("DELETE FROM bus_consumer_event_log WHERE domain = ?", CATEGORY.name());
        domain.setEnabled(true);
        domain.setSchemaUpdate(false);
        properties.setBootstrapServers("unused:9092");
        properties.setRetryBackoffMax(Duration.ofSeconds(1));
        properties.getDomains().put(CATEGORY.name(), domain);
    }

    @AfterEach
    void stop() {
        if (consumers != null) {
            consumers.stop();
        }
    }

    @Test
    void writesMirrorTableAndMapsSoftDelete() {
        start(List.of(mirror()), message(1, 1, "分类一", 0), message(2, 1, "分类二", 1));

        await(() -> committed() == 2);

        assertThat(jdbc.queryForList("SELECT name FROM category_mirror WHERE is_deleted = 0", String.class))
                .containsExactly("分类一");
        assertThat(jdbc.queryForList("SELECT name FROM category_mirror WHERE is_deleted = 1", String.class))
                .containsExactly("分类二");
        await(() -> consumers.status(CATEGORY).isCaughtUp());
    }

    @Test
    void unwritableRecordPausesWithoutCommittingTheFailedBatch() {
        domain.setMaxAttempts(1);
        start(List.of(mirror()), message(1, 1, "超过列长度的分类名称", 0), message(2, 1, "分类二", 0));

        await(() -> consumers.status(CATEGORY).isSuspended());

        assertThat(committed()).isZero();
        assertThat(names()).isEmpty();
        assertThat(eventLogCount()).isZero();
    }

    @Test
    void eventLogRecordsEveryDeliveredMessage() {
        start(List.of(mirror()), message(1, 1, "一", 0), message(1, 2, "v2", 0), message(2, 1, "二", 1));

        await(() -> committed() == 3);

        // 镜像收敛到最新态
        assertThat(names()).containsExactly("v2", "二");
        // 留痕逐条完整记录：3 条消息 3 行，含来源位置与快照 JSON
        assertThat(eventLogCount()).isEqualTo(3);
        Map<String, Object> first = jdbc.queryForMap(
                "SELECT kafka_partition, kafka_offset, payload_json FROM bus_consumer_event_log"
                        + " WHERE event_id = 'e-1-1'");
        assertThat(((Number) first.get("kafka_partition")).intValue()).isZero();
        assertThat(((Number) first.get("kafka_offset")).longValue()).isZero();
        assertThat((String) first.get("payload_json")).contains("\"name\":\"一\"");
    }

    @Test
    void customWriterPathAlsoLogsEvents() {
        List<Long> handled = Collections.synchronizedList(new ArrayList<>());
        start(List.of(), List.of(recordingHandler(handled)),
                message(1, 1, "分类一", 0), message(2, 1, "分类二", 1));

        await(() -> committed() == 2);

        assertThat(handled).containsExactly(1L, 2L);
        assertThat(names()).isEmpty();
        assertThat(eventLogCount()).isEqualTo(2);
    }

    @Test
    void versionConditionKeepsNewerRowWhenOldMessageIsRedelivered() {
        start(List.of(mirror()), message(1, 2, "新", 0), message(1, 1, "旧", 0));

        await(() -> committed() == 2);

        assertThat(names()).containsExactly("新");
    }

    @Test
    void tableNameCanBeOverridden() {
        jdbc.execute("RENAME TABLE category_mirror TO category_custom");
        domain.setTable("category_custom");
        start(List.of(mirror()), message(1, 1, "一", 0));

        await(() -> committed() == 1);

        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM category_custom", Integer.class)).isEqualTo(1);
    }

    @Test
    void customWriterHandlesWithoutWritingMirror() {
        List<Long> handled = Collections.synchronizedList(new ArrayList<>());
        start(List.of(), List.of(recordingHandler(handled)),
                message(1, 1, "分类一", 0), message(2, 1, "分类二", 1));

        await(() -> committed() == 2);

        assertThat(handled).containsExactly(1L, 2L);
        assertThat(names()).isEmpty();
        await(() -> consumers.status(CATEGORY).isCaughtUp());
    }

    @Test
    void jdbcWriterInvokesHandlerAfterMirrorWrite() {
        List<Long> handled = Collections.synchronizedList(new ArrayList<>());
        start(List.of(mirror()), List.of(recordingHandler(handled)), message(1, 1, "分类一", 0));

        await(() -> committed() == 1);

        assertThat(names()).containsExactly("分类一");
        assertThat(handled).containsExactly(1L);
    }

    @Test
    void concurrencyStartsOneKafkaConsumerPerWorkerAndAggregatesStatus() {
        domain.setConcurrency(2);
        TopicPartition second = new TopicPartition(TP.topic(), 1);
        MockConsumer<String, String> firstConsumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        MockConsumer<String, String> secondConsumer = new MockConsumer<>(OffsetResetStrategy.EARLIEST);
        prepare(firstConsumer, TP, 0, message(1, 1, "分区一", 0));
        prepare(secondConsumer, second, 1, message(2, 1, "分区二", 0));
        List<MockConsumer<String, String>> mocks = List.of(firstConsumer, secondConsumer);
        AtomicInteger next = new AtomicInteger();
        DefaultListableBeanFactory beans = new DefaultListableBeanFactory();
        beans.registerSingleton("dataSource", dataSource);
        consumers = new DataSyncConsumersFactory(properties, "demo", beans,
                resolved -> {
                    MockConsumer<String, String> assigned = mocks.get(next.getAndIncrement());
                    return () -> assigned;
                }).create(List.of(mirror()));

        consumers.start();

        await(() -> committed(firstConsumer, TP) == 1);
        await(() -> committed(secondConsumer, second) == 1);
        assertThat(names()).containsExactly("分区一", "分区二");
        assertThat(next.get()).isEqualTo(2);
    }

    @Test
    void rejectsRebuildWithConcurrentConsumersAndRetryWaitBeyondPollInterval() {
        domain.setConcurrency(2);
        domain.setRebuild(true);
        assertThatThrownBy(() -> create(dataSource, List.of(mirror())))
                .hasMessageContaining("rebuild=true 必须使用 concurrency=1");

        domain.setRebuild(false);
        domain.setConcurrency(1);
        domain.setMaxAttempts(16);
        properties.setRetryBackoffMax(Duration.ofSeconds(30));
        assertThatThrownBy(() -> create(dataSource, List.of(mirror())))
                .hasMessageContaining("max.poll.interval.ms");
    }

    @Test
    void rejectsStaticMemberIdWhenMultipleConsumersShareItsValue() {
        domain.setConcurrency(2);
        properties.getKafkaProperties().put("group.instance.id", "fixed-instance");

        assertThatThrownBy(() -> create(dataSource, List.of(mirror())))
                .hasMessageContaining("group.instance.id")
                .hasMessageContaining("不同的静态成员 ID");
    }

    @Test
    void inheritedKafkaPropertiesAreMergedWithoutMutatingConfiguredMaps() {
        properties.getKafkaProperties().put("security.protocol", "SASL_SSL");
        properties.getKafkaProperties().put("sasl.mechanism", "PLAIN");
        domain.getKafkaProperties().put("sasl.mechanism", "SCRAM-SHA-256");

        Map<String, String> merged = properties.kafkaPropertiesFor(CATEGORY.name());

        assertThat(merged).containsEntry("security.protocol", "SASL_SSL")
                .containsEntry("sasl.mechanism", "SCRAM-SHA-256");
        assertThat(properties.getKafkaProperties()).containsEntry("sasl.mechanism", "PLAIN");
        assertThat(properties.kafkaPropertiesFor("other-domain"))
                .containsEntry("sasl.mechanism", "PLAIN");
    }

    @Test
    void failsFastOnMisconfiguration() {
        assertThatThrownBy(() -> create(dataSource, List.of()))
                .hasMessageContaining("没有对应的 MirrorDefinition");
        domain.setWriter("custom");
        assertThatThrownBy(() -> create(dataSource, List.of()))
                .hasMessageContaining("必须注册 ChangeHandler");
        domain.setWriter("memory");
        assertThatThrownBy(() -> create(dataSource, List.of(mirror())))
                .hasMessageContaining("writer 只能是 jdbc 或 custom");
        domain.setWriter("jdbc");
        assertThatThrownBy(() -> create(dataSource, List.of(mirror(), mirror())))
                .hasMessageContaining("重复注册");
        assertThatThrownBy(() -> create(null, List.of(mirror()))).hasMessageContaining("需要 DataSource");
        domain.setSchemaUpdate(true);
        assertThatThrownBy(() -> create(dataSource, List.of(mirror()))).hasMessageContaining("ddl");
        domain.setSchemaUpdate(false);
        domain.setPayloadMode("ID");
        assertThatThrownBy(() -> create(dataSource, List.of(mirror())))
                .hasMessageContaining("SnapshotLoader");
        domain.setPayloadMode("PAYLOAD");
        domain.setConcurrency(0);
        assertThatThrownBy(() -> create(dataSource, List.of(mirror())))
                .hasMessageContaining("concurrency 应在 1 到 64 之间");
        domain.setConcurrency(null);
        domain.setMaxAttempts(0);
        assertThatThrownBy(() -> create(dataSource, List.of(mirror())))
                .hasMessageContaining("max-attempts 应在 1 到 100 之间");
        domain.setMaxAttempts(null);
        properties.getKafkaProperties().put("enable.auto.commit", "true");
        assertThatThrownBy(() -> create(dataSource, List.of(mirror())))
                .hasMessageContaining("不允许覆盖 enable.auto.commit");
        properties.getKafkaProperties().clear();
        properties.setBootstrapServers(null);
        assertThatThrownBy(() -> create(dataSource, List.of(mirror())))
                .hasMessageContaining("data-sync.consumer.bootstrap-servers");
    }

    private static MirrorDefinition<Category> mirror() {
        return MirrorDefinition.of(CATEGORY).table("category_mirror").key("category_id")
                .column("name", category -> category.name).deleted(category -> category.isDeleted).build();
    }

    private static void prepare(MockConsumer<String, String> mock, TopicPartition partition,
                                int partitionNumber, String value) {
        TopicPartition other = new TopicPartition(TP.topic(), 1 - partitionNumber);
        mock.updatePartitions(TP.topic(), List.of(
                new PartitionInfo(TP.topic(), 0, Node.noNode(), null, null),
                new PartitionInfo(TP.topic(), 1, Node.noNode(), null, null)));
        mock.updateBeginningOffsets(Map.of(partition, 0L, other, 0L));
        mock.updateEndOffsets(Map.of(partition, 1L, other, 1L));
        mock.schedulePollTask(() -> {
            mock.rebalance(List.of(partition));
            mock.addRecord(new ConsumerRecord<>(TP.topic(), partitionNumber, 0, "k", value));
        });
    }

    private void start(List<MirrorDefinition<?>> definitions, String... messages) {
        start(definitions, List.of(), messages);
    }

    private void start(List<MirrorDefinition<?>> definitions, List<ChangeHandler<?>> handlers, String... messages) {
        kafka.updatePartitions(TP.topic(), List.of(new PartitionInfo(TP.topic(), 0, Node.noNode(), null, null)));
        kafka.updateBeginningOffsets(Map.of(TP, 0L));
        kafka.updateEndOffsets(Map.of(TP, (long) messages.length));
        kafka.schedulePollTask(() -> {
            kafka.rebalance(List.of(TP));
            for (int i = 0; i < messages.length; i++) {
                kafka.addRecord(new ConsumerRecord<>(TP.topic(), 0, i, "k", messages[i]));
            }
        });
        consumers = create(dataSource, definitions, handlers);
        consumers.start();
    }

    private DataSyncConsumers create(DataSource source, List<MirrorDefinition<?>> definitions) {
        return create(source, definitions, List.of());
    }

    private DataSyncConsumers create(DataSource source, List<MirrorDefinition<?>> definitions,
                                     List<ChangeHandler<?>> handlers) {
        DefaultListableBeanFactory beans = new DefaultListableBeanFactory();
        if (source != null) {
            beans.registerSingleton("dataSource", source);
        }
        for (int i = 0; i < handlers.size(); i++) {
            beans.registerSingleton("changeHandler" + i, handlers.get(i));
        }
        return new DataSyncConsumersFactory(properties, "demo", beans, resolved -> () -> kafka)
                .create(definitions);
    }

    private static ChangeHandler<Category> recordingHandler(List<Long> handled) {
        return ChangeHandler.of(CATEGORY, change -> handled.add(change.getId()));
    }

    private long committed() {
        var offset = kafka.committed(java.util.Set.of(TP)).get(TP);
        return offset == null ? 0 : offset.offset();
    }

    private static long committed(MockConsumer<String, String> mock, TopicPartition partition) {
        var offset = mock.committed(java.util.Set.of(partition)).get(partition);
        return offset == null ? 0 : offset.offset();
    }

    private List<String> names() {
        return jdbc.queryForList("SELECT name FROM category_mirror ORDER BY category_id", String.class);
    }

    private int eventLogCount() {
        return jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_consumer_event_log WHERE domain = ?", Integer.class, CATEGORY.name());
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.currentTimeMillis() + 5000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline) {
                throw new AssertionError("等待超时");
            }
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    private static String message(long id, long version, String name, int deleted) {
        return EnvelopeCodec.write(MessageEnvelope.<Map<String, Object>>builder()
                .eventId("e-" + id + "-" + version).domain("asset-category").schemaVersion(2).tenantId(1L)
                .aggregateId(String.valueOf(id)).aggregateVersion(version).op(Operation.UPDATE)
                .payload(Map.of("id", id, "name", name, "isDeleted", deleted)).build());
    }
}
