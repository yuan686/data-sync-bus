package com.datasync.consumer.mirror;

import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.envelope.EnvelopeCodec;
import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.envelope.Operation;
import com.datasync.consumer.LocalMysql;
import com.datasync.consumer.change.Change;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 在本机专用库验证事件留痕：逐条完整落库、重投幂等、自定义表名生效。
 * @author yuan686
 */
class ConsumerEventLogWriterTest {

    private final JdbcTemplate jdbc = new JdbcTemplate(LocalMysql.openConsumer());

    @BeforeEach
    void clean() {
        jdbc.execute("DROP TABLE IF EXISTS bus_consumer_event_log, bus_consumer_event_log_custom");
    }

    @Test
    void recordsEveryChangeAndIsIdempotentOnRedelivery() {
        createTable(ConsumerEventLogWriter.DEFAULT_TABLE);
        ConsumerEventLogWriter writer = new ConsumerEventLogWriter(jdbc, ConsumerEventLogWriter.DEFAULT_TABLE,
                "property");
        Change<Map> v1 = change("e-1", 1, Operation.UPDATE, "v1", 0);
        Change<Map> v2 = change("e-2", 2, Operation.UPDATE, "v2", 1);
        Change<Map> del = change("e-3", 3, Operation.DELETE, null, 2);

        writer.logBatch(List.of(v1, v2));
        writer.logBatch(List.of(del));
        // 重投同批：event_id 主键 + INSERT IGNORE，不得产生重复行
        writer.logBatch(List.of(v1, v2, del));

        assertEquals(3, jdbc.queryForObject("SELECT COUNT(*) FROM bus_consumer_event_log", Integer.class));

        Map<String, Object> row = jdbc.queryForMap(
                "SELECT * FROM bus_consumer_event_log WHERE event_id = 'e-2'");
        assertEquals("property", row.get("domain"));
        assertEquals(1L, ((Number) row.get("tenant_id")).longValue());
        assertEquals(1L, ((Number) row.get("aggregate_id")).longValue());
        assertEquals(2L, ((Number) row.get("aggregate_version")).longValue());
        assertEquals("UPDATE", row.get("op"));
        assertEquals("CHANGE", row.get("source"));
        assertEquals(0, ((Number) row.get("is_deleted")).intValue());
        assertEquals("bus.v1.property", row.get("topic"));
        assertEquals(0, ((Number) row.get("kafka_partition")).intValue());
        assertEquals(1L, ((Number) row.get("kafka_offset")).longValue());
        assertEquals(2, ((Number) row.get("schema_version")).intValue());
        assertEquals("trace-1", row.get("trace_id"));
        assertNotNull(row.get("received_time"));
        assertEquals("v2", EnvelopeCodec.readPayload((String) row.get("payload_json"), Map.class).get("rank"));

        Map<String, Object> deleted = jdbc.queryForMap(
                "SELECT * FROM bus_consumer_event_log WHERE event_id = 'e-3'");
        assertEquals("DELETE", deleted.get("op"));
        assertEquals(1, ((Number) deleted.get("is_deleted")).intValue());
    }

    @Test
    void keepsIntermediateVersionsThatMirrorOverwrites() {
        createTable(ConsumerEventLogWriter.DEFAULT_TABLE);
        ConsumerEventLogWriter writer = new ConsumerEventLogWriter(jdbc, ConsumerEventLogWriter.DEFAULT_TABLE,
                "property");

        // 同批同聚合 v1、v2：镜像折叠到 v2，留痕必须两行都在
        writer.logBatch(List.of(change("e-1", 1, Operation.UPDATE, "v1", 0),
                change("e-2", 2, Operation.UPDATE, "v2", 1)));

        assertEquals(2, jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_consumer_event_log WHERE aggregate_id = 1", Integer.class));
        // 中间版本 v1 已被镜像覆盖，但留痕仍保留
        assertEquals(1, jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_consumer_event_log WHERE aggregate_id = 1 AND aggregate_version = 1",
                Integer.class));
    }

    @Test
    void customTableNameIsHonored() {
        String table = "bus_consumer_event_log_custom";
        createTable(table);
        ConsumerEventLogWriter writer = new ConsumerEventLogWriter(jdbc, table, "property");

        writer.logBatch(List.of(change("e-1", 1, Operation.UPDATE, "v1", 0)));

        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class));
        assertTrue(jdbc.queryForList("SHOW TABLES LIKE 'bus_consumer_event_log'", String.class).isEmpty(),
                "自定义表名时不得再建默认表");
    }

    private void createTable(String table) {
        jdbc.execute("CREATE TABLE " + table + " (event_id VARCHAR(128) PRIMARY KEY, tenant_id BIGINT NOT NULL,"
                + " domain VARCHAR(64) NOT NULL, aggregate_id BIGINT NOT NULL, aggregate_version BIGINT NOT NULL,"
                + " op VARCHAR(16) NOT NULL, source VARCHAR(16), is_deleted TINYINT NOT NULL DEFAULT 0,"
                + " payload_json LONGTEXT, schema_version INT, trace_id VARCHAR(64), topic VARCHAR(128) NOT NULL,"
                + " kafka_partition INT NOT NULL, kafka_offset BIGINT NOT NULL,"
                + " received_time DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3))");
    }

    private static Change<Map> change(String eventId, long version, Operation op, String rank, long offset) {
        MessageEnvelope<Map> envelope = MessageEnvelope.<Map>builder()
                .eventId(eventId).domain("property").schemaVersion(2).tenantId(1L).aggregateId("1")
                .aggregateVersion(version).op(op).source(ChangeSource.CHANGE).traceId("trace-1")
                .payload(rank == null ? Map.of() : Map.of("rank", rank)).build();
        return Change.of(envelope, Map::of, payload -> 0)
                .withPosition("bus.v1.property", 0, offset);
    }
}
