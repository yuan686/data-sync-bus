package com.datasync.consumer.mirror;

import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.envelope.Operation;
import com.datasync.consumer.LocalMysql;
import com.datasync.consumer.change.Change;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 在本机专用库实际执行写入语句，验证版本条件。
 * @author yuan686
 */
class JdbcChangeWriterTest {

    private final JdbcTemplate jdbc = new JdbcTemplate(LocalMysql.openConsumer());
    private JdbcChangeWriter<Map, Change<Map>> writer;

    @BeforeEach
    void createTable() {
        jdbc.execute("DROP TABLE IF EXISTS mirror");
        jdbc.execute("CREATE TABLE mirror (id BIGINT PRIMARY KEY, tenant_id BIGINT NOT NULL, `rank` VARCHAR(64),"
                + " is_deleted TINYINT NOT NULL, occurred_at DATETIME(3), aggregate_version BIGINT,"
                + " synced_time DATETIME(3))");
        Map<String, Function<Map, Object>> columns = new LinkedHashMap<>();
        columns.put("rank", payload -> payload.get("rank"));
        writer = new JdbcChangeWriter<>(jdbc, "mirror", "id", columns);
    }

    @Test
    void newerVersionOverwritesAndOlderIsIgnored() {
        write(change(2, Operation.UPDATE, "v2"));
        write(change(3, Operation.UPDATE, "v3"));
        write(change(1, Operation.UPDATE, "v1"));

        assertRow("v3", 0, 3);
    }

    @Test
    void replayedOldUpdateDoesNotReviveDeletedRow() {
        write(change(1, Operation.UPDATE, "v1"));
        write(change(3, Operation.DELETE, null));
        write(change(2, Operation.UPDATE, "v2"));

        assertRow("v1", 1, 3);
    }

    @Test
    void replayedOldDeleteDoesNotRemoveNewerRow() {
        write(change(3, Operation.UPDATE, "v3"));
        write(change(2, Operation.DELETE, null));

        assertRow("v3", 0, 3);
    }

    @Test
    void legacyMessagesWithoutVersionStillApplyInOrder() {
        write(change(0, Operation.UPDATE, "first"));
        write(change(0, Operation.UPDATE, "second"));

        assertRow("second", 0, 0);
    }

    @Test
    void rowWithoutStoredVersionAcceptsUpdate() {
        jdbc.update("INSERT INTO mirror (id, tenant_id, `rank`, is_deleted) VALUES (1, 1, 'old', 0)");

        write(change(1, Operation.UPDATE, "v1"));

        assertRow("v1", 0, 1);
    }

    @Test
    void sameBatchCreateThenDeleteKeepsLastSnapshot() {
        writer.upsertBatch(List.of(change(1, Operation.CREATE, "created"), change(2, Operation.DELETE, null)));

        assertRow("created", 1, 2);
    }

    @Test
    void versionIsAssignedLastBecauseMysqlEvaluatesLeftToRight() {
        for (String sql : List.of(writer.upsertSql(), writer.deleteSql())) {
            String updates = sql.substring(sql.indexOf("ON DUPLICATE KEY UPDATE"));
            assertTrue(updates.lastIndexOf("aggregate_version = CASE") > updates.lastIndexOf("synced_time = CASE"), sql);
        }
    }

    private void write(Change<Map> change) {
        writer.upsertBatch(List.of(change));
    }

    private void assertRow(String rank, int deleted, long version) {
        Map<String, Object> row = jdbc.queryForMap(
                "SELECT `rank` AS r, is_deleted AS d, aggregate_version AS v FROM mirror WHERE id = 1");
        assertEquals(rank, row.get("r"));
        assertEquals(deleted, ((Number) row.get("d")).intValue());
        assertEquals(version, ((Number) row.get("v")).longValue());
    }

    private static Change<Map> change(long version, Operation op, String rank) {
        MessageEnvelope<Map> envelope = MessageEnvelope.<Map>builder()
                .eventId("e-" + version).domain("property").schemaVersion(2).tenantId(1L).aggregateId("1")
                .aggregateVersion(version).op(op).payload(rank == null ? Map.of() : Map.of("rank", rank)).build();
        return Change.of(envelope, Map::of, payload -> 0);
    }
}
