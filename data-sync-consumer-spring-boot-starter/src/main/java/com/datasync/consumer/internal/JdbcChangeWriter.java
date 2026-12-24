package com.datasync.consumer.internal;

import com.datasync.consumer.Change;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * 通用 JDBC 写入：按主键整行 UPSERT，删除只置 is_deleted=1。
 *
 * <p>只有消息的 aggregate_version 不小于已存版本时才更新，重复投递与旧消息重放不会覆盖新数据。
 * 版本相等代表同一事件，或没有版本号的 v1 消息。
 * 同批同一主键以最大版本为准；若最大版本是 DELETE，先落下同批最后一条非删除快照，再置删除。</p>
 *
 * @param <P> 整行内容
 * @param <C> 变更
 *
 * @author yuan686
 */
public class JdbcChangeWriter<P, C extends Change<P>> implements ChangeWriter<C> {

    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9_]+(\\.[A-Za-z0-9_]+)?");

    private final JdbcTemplate jdbcTemplate;
    private final String keyColumn;
    private final Map<String, Function<P, Object>> columns;
    private final String upsertSql;
    private final String deleteSql;
    private final TransactionTemplate tx;

    public JdbcChangeWriter(JdbcTemplate jdbcTemplate, String table, String keyColumn,
                            Map<String, Function<P, Object>> columns) {
        this(jdbcTemplate, table, keyColumn, columns, null);
    }

    public JdbcChangeWriter(JdbcTemplate jdbcTemplate, String table, String keyColumn,
                            Map<String, Function<P, Object>> columns, TransactionTemplate tx) {
        if (table == null || !NAME.matcher(table).matches()) {
            throw new IllegalArgumentException("镜像表名只允许字母、数字、下划线，可带库名：" + table);
        }
        if (keyColumn == null || !NAME.matcher(keyColumn).matches()) {
            throw new IllegalArgumentException("主键列名不合法：" + keyColumn);
        }
        if (columns.keySet().stream().anyMatch(c -> c == null || !NAME.matcher(c).matches())) {
            throw new IllegalArgumentException("业务列名不合法");
        }
        this.jdbcTemplate = jdbcTemplate;
        this.keyColumn = keyColumn;
        this.columns = new LinkedHashMap<>(columns);
        this.upsertSql = buildUpsertSql(table, this.columns.keySet());
        this.deleteSql = buildDeleteSql(table);
        this.tx = tx;
    }

    @Override
    public void upsertBatch(List<C> changes) {
        if (changes.isEmpty()) {
            return;
        }
        List<Object[]> upserts = new ArrayList<>();
        List<Object[]> deletes = new ArrayList<>();
        for (BatchLatest.Kept<C> kept : BatchLatest.collapse(changes)) {
            C change = kept.latest();
            if (change.isRemoved()) {
                if (kept.snapshotBeforeDelete() != null) {
                    upserts.add(args(kept.snapshotBeforeDelete()));
                }
                deletes.add(new Object[]{change.getId(), change.getTenantId(), occurredAt(change),
                        change.getAggregateVersion()});
            } else {
                upserts.add(args(change));
            }
        }
        Runnable write = () -> {
            if (!upserts.isEmpty()) {
                jdbcTemplate.batchUpdate(upsertSql, upserts);
            }
            if (!deletes.isEmpty()) {
                jdbcTemplate.batchUpdate(deleteSql, deletes);
            }
        };
        if (tx == null) {
            write.run();
            return;
        }
        tx.executeWithoutResult(status -> write.run());
    }

    private Object[] args(C change) {
        P payload = change.getPayload();
        if (payload == null) {
            throw new IllegalStateException("非 DELETE 消息缺少整行 payload，拒绝写镜像 aggregateId=" + change.getId());
        }
        Object[] values = new Object[columns.size() + 5];
        int i = 0;
        values[i++] = change.getId();
        values[i++] = change.getTenantId();
        for (Function<P, Object> extractor : columns.values()) {
            values[i++] = extractor.apply(payload);
        }
        values[i++] = change.isDeleted() ? 1 : 0;
        values[i++] = occurredAt(change);
        values[i] = change.getAggregateVersion();
        return values;
    }

    private static Timestamp occurredAt(Change<?> change) {
        return change.getOccurredAt() == null ? null : Timestamp.from(change.getOccurredAt().toInstant());
    }

    private String buildUpsertSql(String table, java.util.Set<String> names) {
        List<String> all = new ArrayList<>();
        all.add(keyColumn);
        all.add("tenant_id");
        all.addAll(names);
        all.add("is_deleted");
        all.add("occurred_at");
        all.add("aggregate_version");
        String cols = all.stream().map(JdbcChangeWriter::quote).collect(Collectors.joining(", "));
        String marks = all.stream().map(c -> "?").collect(Collectors.joining(", "));
        List<String> updated = new ArrayList<>(names);
        updated.add("is_deleted");
        updated.add("occurred_at");
        return "INSERT INTO " + quote(table) + " (" + cols + ", synced_time) VALUES (" + marks + ", NOW(3))"
                + " ON DUPLICATE KEY UPDATE " + updatesIfNotStale(updated);
    }

    private String buildDeleteSql(String table) {
        return "INSERT INTO " + quote(table) + " (" + quote(keyColumn)
                + ", tenant_id, is_deleted, occurred_at, aggregate_version, synced_time)"
                + " VALUES (?, ?, 1, ?, ?, NOW(3)) ON DUPLICATE KEY UPDATE "
                + updatesIfNotStale(List.of("is_deleted", "occurred_at"));
    }

    /** MySQL 从左到右赋值，后面的列会读到前面的新值，所以 aggregate_version 必须最后更新。 */
    private static String updatesIfNotStale(List<String> names) {
        String condition = "VALUES(aggregate_version) >= COALESCE(aggregate_version, 0)";
        List<String> updates = new ArrayList<>();
        for (String name : names) {
            String column = quote(name);
            updates.add(column + " = CASE WHEN " + condition + " THEN VALUES(" + column + ") ELSE " + column + " END");
        }
        updates.add("synced_time = CASE WHEN " + condition + " THEN NOW(3) ELSE synced_time END");
        updates.add("aggregate_version = CASE WHEN " + condition
                + " THEN VALUES(aggregate_version) ELSE aggregate_version END");
        return String.join(", ", updates);
    }

    private static String quote(String name) {
        return "`" + name.replace(".", "`.`") + "`";
    }

    /** @return upsert 语句，单测用 */
    public String upsertSql() {
        return upsertSql;
    }

    /** @return 删除语句，单测用 */
    public String deleteSql() {
        return deleteSql;
    }
}
