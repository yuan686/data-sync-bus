package com.datasync.starter.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.ArrayList;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * 生产端总线表：缺表则按 classpath 内 CREATE 脚本创建，已有表跳过。不修改已有表。
 * 默认不执行，由 {@code bus.schema-update=true} 打开；建表后会检查必需列，旧表缺列时启动失败。
 *
 * @author yuan686
 */
@Slf4j
public final class ProducerSchemaInitializer {

    private static final List<String[]> TABLES = List.of(
            new String[]{"002-bus-aggregate-version.sql", "bus_aggregate_version"},
            new String[]{"001-bus-outbox.sql", "bus_outbox"},
            new String[]{"004-bus-dead-letter.sql", "bus_dead_letter"},
            new String[]{"005-bus-republish-batch.sql", "bus_republish_batch"});

    private ProducerSchemaInitializer() {
    }

    /**
     * 创建缺失表并校验必需列，不添加或修改已有列。
     *
     * @param jdbc 使用绑定数据源或默认数据源的模板
     * @throws IllegalStateException 未指定默认库，或已有表缺少当前版本需要的列
     */
    public static void update(JdbcTemplate jdbc) {
        for (String[] table : TABLES) {
            createIfMissing(jdbc, table[1], "META-INF/data-sync/" + table[0]);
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
        for (String[] table : TABLES) {
            String name = table[1];
            List<String> existing = jdbc.queryForList(
                    "SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
                    String.class, schema, name);
            if (existing.isEmpty()) {
                missing.add("缺少表 " + name);
                continue;
            }
            List<String> actual = jdbc.queryForList(
                    "SELECT column_name FROM information_schema.columns WHERE table_schema = ? AND table_name = ?",
                    String.class, schema, name).stream().map(value -> value.toLowerCase(Locale.ROOT)).toList();
            for (String column : requiredColumns(load("META-INF/data-sync/" + table[0]))) {
                if (!actual.contains(column)) {
                    missing.add(name + "." + column);
                }
            }
        }
        if (!missing.isEmpty()) {
            throw new IllegalStateException("生产端总线表结构不完整，缺少：" + String.join("、", missing)
                    + "。schema-update 不修改已有表，请按 META-INF/data-sync 脚本手工升级后重启");
        }
    }

    private static List<String> requiredColumns(String sql) {
        return Pattern.compile("(?m)^\\s*`([a-z0-9_]+)`\\s+").matcher(sql).results()
                .map(match -> match.group(1)).toList();
    }

    private static String schema(JdbcTemplate jdbc) {
        String schema = jdbc.queryForObject("SELECT DATABASE()", String.class);
        if (schema == null || schema.isBlank()) {
            throw new IllegalStateException("检查生产端总线表需要 JDBC URL 指定默认数据库（SELECT DATABASE() 为空）");
        }
        return schema;
    }

    private static void createIfMissing(JdbcTemplate jdbc, String table, String ddl) {
        String schema = schema(jdbc);
        List<String> existing = jdbc.queryForList(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
                String.class, schema, table).stream().map(name -> name.toLowerCase(Locale.ROOT)).toList();
        if (!existing.isEmpty()) {
            return;
        }
        jdbc.execute("CREATE TABLE IF NOT EXISTS `" + table + "` " + definition(load(ddl), table, ddl));
        log.info("表 {} 不存在，已按脚本 {} 创建", table, ddl);
    }

    private static String load(String ddl) {
        try {
            return new ClassPathResource(ddl).getContentAsString(StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("读取建表脚本失败：" + ddl, e);
        }
    }

    static String definition(String sql, String defaultTable, String ddl) {
        String text = sql.lines().filter(line -> !line.isBlank() && !line.trim().startsWith("--"))
                .collect(Collectors.joining("\n"));
        Matcher create = Pattern.compile("CREATE TABLE (?:IF NOT EXISTS )?`?" + Pattern.quote(defaultTable)
                + "`?\\s*(\\(.*?\\n\\)[^;]*)", Pattern.CASE_INSENSITIVE | Pattern.DOTALL).matcher(text);
        if (!create.find()) {
            throw new IllegalStateException("脚本 " + ddl + " 里没有表 " + defaultTable + " 的 CREATE TABLE");
        }
        return create.group(1);
    }
}
