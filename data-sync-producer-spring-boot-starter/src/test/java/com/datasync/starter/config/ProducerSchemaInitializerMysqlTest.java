package com.datasync.starter.config;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 在本机专用库验证生产端只建缺失表，已有表跳过。
 * @author yuan686
 */
class ProducerSchemaInitializerMysqlTest {

    private final JdbcTemplate jdbc = new JdbcTemplate(LocalMysql.openProducer());

    @BeforeEach
    void dropProducerTables() {
        jdbc.execute("DROP TABLE IF EXISTS bus_outbox, bus_aggregate_version, bus_dead_letter, bus_republish_batch");
    }

    @Test
    void createsMissingTablesAndSkipsExistingOnes() {
        ProducerSchemaInitializer.update(jdbc);

        assertThat(tables()).containsExactlyInAnyOrder(
                "bus_aggregate_version", "bus_outbox", "bus_dead_letter", "bus_republish_batch");
        assertThat(indexes("bus_outbox")).contains("idx_aggregate_open");

        jdbc.execute("ALTER TABLE bus_outbox COMMENT='keep-existing'");
        ProducerSchemaInitializer.update(jdbc);

        assertThat(jdbc.queryForObject(
                "SELECT table_comment FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'bus_outbox'",
                String.class)).isEqualTo("keep-existing");
    }

    @Test
    void updateDetectsMissingColumnsInExistingTablesWithoutAlteringThem() {
        ProducerSchemaInitializer.update(jdbc);
        jdbc.execute("ALTER TABLE bus_outbox DROP COLUMN trace_id");

        assertThatThrownBy(() -> ProducerSchemaInitializer.update(jdbc))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("bus_outbox.trace_id")
                .hasMessageContaining("不修改已有表");
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() "
                        + "AND table_name = 'bus_outbox' AND column_name = 'trace_id'", Integer.class)).isZero();
    }

    private List<String> tables() {
        return jdbc.queryForList(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = DATABASE()",
                String.class);
    }

    private List<String> indexes(String table) {
        return jdbc.queryForList(
                "SELECT DISTINCT index_name FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name = ?",
                String.class, table);
    }
}
