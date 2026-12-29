package com.datasync.consumer.config;

import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 验证 MirrorSchemaInitializer 的行为。
 * @author yuan686
 */
class MirrorSchemaInitializerTest {

    private static final String DDL = "ddl/category_mirror.sql";

    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);

    @Test
    void createsMissingTableWithConfiguredName() {
        existing(List.of(), List.of());

        MirrorSchemaInitializer.update(jdbc, "demo.category_custom", "category_mirror", DDL);

        assertThat(executed(1)).singleElement().asString()
                .startsWith("CREATE TABLE IF NOT EXISTS `demo`.`category_custom` (")
                .contains("'主键（总线消息键）").endsWith("COMMENT='分类镜像表'");
    }

    @Test
    void addsOnlyMissingColumnsAndIndexes() {
        existing(List.of("CATEGORY_ID", "tenant_id"), List.of("PRIMARY"));

        MirrorSchemaInitializer.update(jdbc, "demo.category_mirror", "category_mirror", DDL);

        assertThat(executed(2)).containsExactly(
                "ALTER TABLE `demo`.`category_mirror` ADD COLUMN `name` varchar(64) DEFAULT NULL COMMENT '名称'",
                "ALTER TABLE `demo`.`category_mirror` ADD KEY `idx_tenant` (`tenant_id`, `category_id`) COMMENT '索引：按租户查询分类镜像'");
    }

    @Test
    void rejectsIllegalTableNameAndMismatchedScript() {
        assertThatThrownBy(() -> MirrorSchemaInitializer.update(jdbc, "a;drop", "category_mirror", DDL))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> MirrorSchemaInitializer.update(jdbc, "demo.x", "other", DDL))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("other");
    }

    private void existing(List<String> columns, List<String> indexes) {
        when(jdbc.queryForList(contains("columns"), eq(String.class), any(), any())).thenReturn(columns);
        when(jdbc.queryForList(contains("statistics"), eq(String.class), any(), any())).thenReturn(indexes);
    }

    private List<String> executed(int times) {
        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(jdbc, atLeast(times)).execute(sql.capture());
        return sql.getAllValues();
    }
}
