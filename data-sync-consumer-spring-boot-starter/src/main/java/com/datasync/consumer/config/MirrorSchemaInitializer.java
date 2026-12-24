package com.datasync.consumer.config;

import lombok.extern.slf4j.Slf4j;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * 按建表脚本初始化：缺表则创建，已有表则补齐缺失的列和索引。不删表、不删列、不改已有列。
 * 脚本要求每列、每个索引各占一行，名称用反引号。
 *
 * @author yuan686
 */
@Slf4j
final class MirrorSchemaInitializer {

    private static final Pattern TABLE = Pattern.compile("[A-Za-z0-9_]+(\\.[A-Za-z0-9_]+)?");
    private static final Pattern COLUMN = Pattern.compile("^`([^`]+)`.*");
    private static final Pattern INDEX = Pattern.compile("^(?:UNIQUE )?(?:KEY|INDEX) `([^`]+)`.*",
            Pattern.CASE_INSENSITIVE);

    private MirrorSchemaInitializer() {
    }

    /**
     * @param table        实际表名，可带库名
     * @param defaultTable 脚本里的表名
     * @param ddl          脚本的 classpath 路径
     */
    static void update(JdbcTemplate jdbc, String table, String defaultTable, String ddl) {
        if (table == null || !TABLE.matcher(table).matches()) {
            throw new IllegalArgumentException("表名只允许字母、数字、下划线，可带库名：" + table);
        }
        Script script = parse(load(ddl), defaultTable, ddl);
        String quoted = "`" + table.replace(".", "`.`") + "`";
        int dot = table.indexOf('.');
        String schema = dot < 0 ? jdbc.queryForObject("SELECT DATABASE()", String.class) : table.substring(0, dot);
        String name = table.substring(dot + 1);
        List<String> columns = names(jdbc, "SELECT column_name FROM information_schema.columns"
                + " WHERE table_schema = ? AND table_name = ?", schema, name);
        if (columns.isEmpty()) {
            jdbc.execute("CREATE TABLE IF NOT EXISTS " + quoted + " " + script.definition());
            log.info("表 {} 不存在，已按脚本 {} 创建", table, ddl);
            return;
        }
        addMissing(jdbc, quoted, "ADD COLUMN ", script.columns(), columns);
        addMissing(jdbc, quoted, "ADD ", script.indexes(), names(jdbc, "SELECT DISTINCT index_name"
                + " FROM information_schema.statistics WHERE table_schema = ? AND table_name = ?", schema, name));
    }

    private static void addMissing(JdbcTemplate jdbc, String table, String action, Map<String, String> expected,
                                   List<String> existing) {
        expected.forEach((name, definition) -> {
            if (!existing.contains(name)) {
                jdbc.execute("ALTER TABLE " + table + " " + action + definition);
                log.info("表 {} 已补齐 {}", table, name);
            }
        });
    }

    private static List<String> names(JdbcTemplate jdbc, String sql, String schema, String table) {
        return jdbc.queryForList(sql, String.class, schema, table).stream()
                .map(name -> name.toLowerCase(Locale.ROOT)).toList();
    }

    private static String load(String ddl) {
        try {
            return new ClassPathResource(ddl).getContentAsString(StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("读取建表脚本失败：" + ddl, e);
        }
    }

    /** @param definition 建表语句中表名之后的部分 */
    record Script(String definition, Map<String, String> columns, Map<String, String> indexes) {
    }

    static Script parse(String sql, String defaultTable, String ddl) {
        String text = sql.lines().filter(line -> !line.isBlank() && !line.trim().startsWith("--"))
                .collect(Collectors.joining("\n"));
        Matcher create = Pattern.compile("CREATE TABLE (?:IF NOT EXISTS )?`?" + Pattern.quote(defaultTable)
                + "`?\\s*(\\(.*?\\n\\)[^;]*)", Pattern.CASE_INSENSITIVE | Pattern.DOTALL).matcher(text);
        if (!create.find()) {
            throw new IllegalStateException("脚本 " + ddl + " 里没有表 " + defaultTable + " 的 CREATE TABLE");
        }
        String definition = create.group(1);
        Map<String, String> columns = new LinkedHashMap<>();
        Map<String, String> indexes = new LinkedHashMap<>();
        definition.lines().map(String::trim).map(line -> line.endsWith(",") ? line.substring(0, line.length() - 1) : line)
                .forEach(line -> {
                    collect(COLUMN, line, columns);
                    collect(INDEX, line, indexes);
                });
        if (columns.isEmpty()) {
            throw new IllegalStateException("脚本 " + ddl + " 没有解析到列");
        }
        return new Script(definition, columns, indexes);
    }

    private static void collect(Pattern pattern, String line, Map<String, String> target) {
        Matcher matcher = pattern.matcher(line);
        if (matcher.matches()) {
            target.put(matcher.group(1).toLowerCase(Locale.ROOT), line);
        }
    }
}
