package com.datasync.starter.config;

import com.datasync.common.support.SqlTexts;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

/**
 * 生产端总线表：缺表则按 classpath 内 CREATE 脚本创建，已有表跳过。不修改已有表。
 * 默认不执行，由 {@code bus.schema-update=true} 打开；建表后会检查必需列，旧表缺列时启动失败。
 *
 * @author yuan686
 */
@Slf4j
public final class ProducerSchemaInitializer {

    private static final String SCRIPT_DIR = "META-INF/data-sync/";
    private static final Pattern COLUMN_PATTERN = Pattern.compile("(?m)^\\s*`([a-z0-9_]+)`\\s+");
    private static final String TABLE_QUERY =
            "SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_name = ?";
    private static final String COLUMN_QUERY =
            "SELECT column_name FROM information_schema.columns WHERE table_schema = ? AND table_name = ?";
    private static final String SCHEMA_QUERY = "SELECT DATABASE()";

    private record TableSpec(String resource, String name) {
    }

    private static final List<TableSpec> TABLES = List.of(
            new TableSpec(SCRIPT_DIR + "002-bus-aggregate-version.sql", "bus_aggregate_version"),
            new TableSpec(SCRIPT_DIR + "001-bus-outbox.sql", "bus_outbox"),
            new TableSpec(SCRIPT_DIR + "004-bus-dead-letter.sql", "bus_dead_letter"),
            new TableSpec(SCRIPT_DIR + "005-bus-republish-batch.sql", "bus_republish_batch"));

    private ProducerSchemaInitializer() {
    }

    /**
     * 创建缺失表并校验必需列，不添加或修改已有列。
     *
     * @param jdbc 使用绑定数据源或默认数据源的模板
     * @throws IllegalStateException 未指定默认库，或已有表缺少当前版本需要的列
     */
    public static void update(JdbcTemplate jdbc) {
        for (TableSpec table : TABLES) {
            createIfMissing(jdbc, table.name(), table.resource());
        }
        validate(jdbc);
    }

    /**
     * 只检查表与必需列，不执行 DDL，可供手工迁移前的运维检查调用。
     *
     * @param jdbc 使用目标数据源的模板
     * @throws IllegalStateException 表缺失、已有表缺列或未指定默认库
     */
    public static void validate(JdbcTemplate jdbc) {
        String schema = schema(jdbc);
        List<String> missing = new ArrayList<>();
        for (TableSpec table : TABLES) {
            if (existingTables(jdbc, schema, table.name()).isEmpty()) {
                missing.add("缺少表 " + table.name());
                continue;
            }
            List<String> actual = jdbc.queryForList(COLUMN_QUERY, String.class, schema, table.name()).stream()
                    .map(value -> value.toLowerCase(Locale.ROOT)).toList();
            for (String column : requiredColumns(SqlTexts.readClasspath(table.resource()))) {
                if (!actual.contains(column)) {
                    missing.add(table.name() + "." + column);
                }
            }
        }
        if (!missing.isEmpty()) {
            throw new IllegalStateException("生产端总线表结构不完整，缺少：" + String.join("、", missing)
                    + "。schema-update 不修改已有表，请按 META-INF/data-sync 脚本手工升级后重启");
        }
    }

    private static List<String> requiredColumns(String sql) {
        return COLUMN_PATTERN.matcher(sql).results()
                .map(match -> match.group(1)).toList();
    }

    private static String schema(JdbcTemplate jdbc) {
        String schema = jdbc.queryForObject(SCHEMA_QUERY, String.class);
        if (schema == null || schema.isBlank()) {
            throw new IllegalStateException("检查生产端总线表需要 JDBC URL 指定默认数据库（SELECT DATABASE() 为空）");
        }
        return schema;
    }

    private static List<String> existingTables(JdbcTemplate jdbc, String schema, String table) {
        return jdbc.queryForList(TABLE_QUERY, String.class, schema, table).stream()
                .map(name -> name.toLowerCase(Locale.ROOT)).toList();
    }

    private static void createIfMissing(JdbcTemplate jdbc, String table, String resource) {
        String schema = schema(jdbc);
        if (!existingTables(jdbc, schema, table).isEmpty()) {
            return;
        }
        String sql = SqlTexts.readClasspath(resource);
        jdbc.execute("CREATE TABLE IF NOT EXISTS `" + table + "` " + definition(sql, table, resource));
        log.info("表 {} 不存在，已按脚本 {} 创建", table, resource);
    }

    static String definition(String sql, String defaultTable, String ddl) {
        return SqlTexts.createTableDefinition(sql, defaultTable, ddl);
    }
}
