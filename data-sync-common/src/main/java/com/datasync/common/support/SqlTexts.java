package com.datasync.common.support;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * SQL 文本处理共用入口：建表脚本读取与解析、标识符校验、占位符拼接。
 *
 * @author yuan686
 */
public final class SqlTexts {

    private static final String CREATE_TABLE_PREFIX = "CREATE TABLE (?:IF NOT EXISTS )?`?";
    private static final String CREATE_SUFFIX = "`?\\s*(\\(.*?\\n\\)[^;]*)";
    private static final Pattern IDENTIFIER = Pattern.compile("[A-Za-z0-9_]+(\\.[A-Za-z0-9_]+)?");

    private SqlTexts() {
    }

    /**
     * 读取 classpath 下的建表脚本。
     *
     * @param resource classpath 路径
     * @return UTF-8 文本
     * @throws IllegalStateException 读取失败
     */
    public static String readClasspath(String resource) {
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        if (loader == null) {
            loader = SqlTexts.class.getClassLoader();
        }
        try (InputStream source = loader.getResourceAsStream(resource)) {
            if (source == null) {
                throw new IllegalStateException("读取建表脚本失败：" + resource);
            }
            return new String(source.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("读取建表脚本失败：" + resource, e);
        }
    }

    /**
     * 提取建表脚本中目标表名之后、分号之前的定义部分。
     *
     * @param sql    脚本全文
     * @param table  默认表名
     * @param source 脚本路径或名称，用于错误提示
     * @return CREATE TABLE 括号内及表选项定义
     * @throws IllegalStateException 脚本内未找到对应 CREATE TABLE
     */
    public static String createTableDefinition(String sql, String table, String source) {
        String text = sql.lines().filter(line -> !line.isBlank() && !line.trim().startsWith("--"))
                .collect(Collectors.joining("\n"));
        var create = Pattern.compile(CREATE_TABLE_PREFIX + Pattern.quote(table) + CREATE_SUFFIX,
                        Pattern.CASE_INSENSITIVE | Pattern.DOTALL).matcher(text);
        if (!create.find()) {
            throw new IllegalStateException("脚本 " + source + " 里没有表 " + table + " 的 CREATE TABLE");
        }
        return create.group(1);
    }

    /**
     * @param value 标识符
     * @return 是否为合法表名/列名（可带库名）
     */
    public static boolean isIdentifier(String value) {
        return value != null && IDENTIFIER.matcher(value).matches();
    }

    /**
     * 生成指定数量的 JDBC 占位符列表。
     *
     * @param count 占位符个数
     * @return 例如 {@code ?, ?, ?}
     */
    public static String placeholders(int count) {
        return count <= 1 ? "?" : "?" + ", ?".repeat(count - 1);
    }

    /**
     * 用反引号引用表名或列名，支持 {@code db.table} 形式。
     *
     * @param name 标识符，调用方保证合法
     * @return 例如 {@code `db`.`table`}
     */
    public static String quote(String name) {
        return "`" + name.replace(".", "`.`") + "`";
    }
}
