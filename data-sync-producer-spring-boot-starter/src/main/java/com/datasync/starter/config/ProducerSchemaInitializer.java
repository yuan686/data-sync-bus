package com.datasync.starter.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * 生产端总线表：缺表则按 classpath 内 CREATE 脚本创建，已有表跳过。不改已有表。
 * 默认不执行，由 {@code bus.schema-update=true} 打开。
 *
 * @author yuan686
 */
@Slf4j
final class ProducerSchemaInitializer {

    private static final List<String[]> TABLES = List.of(
            new String[]{"002-bus-aggregate-version.sql", "bus_aggregate_version"},
            new String[]{"001-bus-outbox.sql", "bus_outbox"},
            new String[]{"004-bus-dead-letter.sql", "bus_dead_letter"},
            new String[]{"005-bus-republish-batch.sql", "bus_republish_batch"});

    private ProducerSchemaInitializer() {
    }

    static void update(JdbcTemplate jdbc) {
        for (String[] table : TABLES) {
            createIfMissing(jdbc, table[1], "META-INF/data-sync/" + table[0]);
        }
    }

    private static void createIfMissing(JdbcTemplate jdbc, String table, String ddl) {
        String schema = jdbc.queryForObject("SELECT DATABASE()", String.class);
        if (schema == null || schema.isBlank()) {
            throw new IllegalStateException("bus.schema-update=true 需要 JDBC URL 指定默认数据库（SELECT DATABASE() 为空）");
        }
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
