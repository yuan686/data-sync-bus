package com.datasync.consumer.mirror;

import com.datasync.common.support.BusConstants;
import com.datasync.common.support.SqlTexts;
import com.datasync.consumer.change.Change;
import com.datasync.consumer.change.ChangeWriter;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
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

    private static final int FIXED_COLUMN_COUNT = 5;
    private static final String NOW_MILLIS_EXPR = "NOW(3)";
    private static final Set<String> RESERVED_COLUMNS = Set.of(MirrorDefinition.COLUMN_TENANT_ID,
            MirrorDefinition.COLUMN_IS_DELETED, MirrorDefinition.COLUMN_OCCURRED_AT,
            MirrorDefinition.COLUMN_AGGREGATE_VERSION, MirrorDefinition.COLUMN_SYNCED_TIME);
    private static final String VERSION_CONDITION =
            "VALUES(" + MirrorDefinition.COLUMN_AGGREGATE_VERSION + ") >= COALESCE("
                    + MirrorDefinition.COLUMN_AGGREGATE_VERSION + ", 0)";

    private final JdbcTemplate jdbcTemplate;
    private final String keyColumn;
    private final Map<String, Function<P, Object>> columns;
    private final String upsertSql;
    private final String deleteSql;
    private final TransactionTemplate tx;
    private final ConsumerEventLogWriter eventLog;

    public JdbcChangeWriter(JdbcTemplate jdbcTemplate, String table, String keyColumn,
                            Map<String, Function<P, Object>> columns) {
        this(jdbcTemplate, table, keyColumn, columns, null, null);
    }

    public JdbcChangeWriter(JdbcTemplate jdbcTemplate, String table, String keyColumn,
                            Map<String, Function<P, Object>> columns, TransactionTemplate tx) {
        this(jdbcTemplate, table, keyColumn, columns, tx, null);
    }

    public JdbcChangeWriter(JdbcTemplate jdbcTemplate, String table, String keyColumn,
                            Map<String, Function<P, Object>> columns, TransactionTemplate tx,
                            ConsumerEventLogWriter eventLog) {
        if (!SqlTexts.isIdentifier(table)) {
            throw new IllegalArgumentException("镜像表名只允许字母、数字、下划线，可带库名：" + table);
        }
        if (!SqlTexts.isIdentifier(keyColumn)) {
            throw new IllegalArgumentException("主键列名不合法：" + keyColumn);
        }
        if (columns.keySet().stream().anyMatch(c -> !SqlTexts.isIdentifier(c))) {
            throw new IllegalArgumentException("业务列名不合法");
        }
        for (String column : columns.keySet()) {
            if (column.equals(keyColumn) || RESERVED_COLUMNS.contains(column)) {
                throw new IllegalArgumentException("业务列不能与主键列或总线维护列重名：" + column);
            }
        }
        this.jdbcTemplate = jdbcTemplate;
        this.keyColumn = keyColumn;
        this.columns = new LinkedHashMap<>(columns);
        this.upsertSql = buildUpsertSql(table, this.columns.keySet());
        this.deleteSql = buildDeleteSql(table);
        this.tx = tx;
        this.eventLog = eventLog;
    }

    @Override
    public void upsertBatch(List<C> changes) {
        if (changes.isEmpty()) {
            return;
        }
        List<BatchLatest.Kept<C>> kept = BatchLatest.collapse(changes);
        // 按主键升序执行批量 UPSERT：并行消费实例（如再均衡期间的双活）对同一批主键的加锁顺序一致，降低死锁概率。
        kept.sort(Comparator.comparing(k -> k.latest().getId(), Comparator.nullsLast(Comparator.naturalOrder())));
        List<Object[]> upserts = new ArrayList<>();
        List<Object[]> deletes = new ArrayList<>();
        for (BatchLatest.Kept<C> entry : kept) {
            C change = entry.latest();
            if (change.isRemoved()) {
                if (entry.snapshotBeforeDelete() != null) {
                    upserts.add(args(entry.snapshotBeforeDelete()));
                }
                deletes.add(new Object[]{change.getId(), change.getTenantId(), occurredAt(change),
                        change.getAggregateVersion()});
            } else {
                upserts.add(args(change));
            }
        }
        Runnable write = () -> {
            if (eventLog != null) {
                // 事件留痕记录原始消息列表（含同批同聚合的中间版本），与镜像写入同一事务：
                // 任一步失败整批回滚、位点不前进，由消费重试补齐；重投时 INSERT IGNORE 幂等。
                eventLog.logBatch(changes);
            }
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
        Object[] values = new Object[columns.size() + FIXED_COLUMN_COUNT];
        int i = 0;
        values[i++] = change.getId();
        values[i++] = change.getTenantId();
        for (Function<P, Object> extractor : columns.values()) {
            values[i++] = extractor.apply(payload);
        }
        values[i++] = change.isDeleted() ? BusConstants.DELETED : BusConstants.NOT_DELETED;
        values[i++] = occurredAt(change);
        values[i] = change.getAggregateVersion();
        return values;
    }

    private static Timestamp occurredAt(Change<?> change) {
        return change.getOccurredAt() == null ? null : Timestamp.from(change.getOccurredAt().toInstant());
    }

    private String buildUpsertSql(String table, Set<String> names) {
        List<String> all = new ArrayList<>();
        all.add(keyColumn);
        all.add(MirrorDefinition.COLUMN_TENANT_ID);
        all.addAll(names);
        all.add(MirrorDefinition.COLUMN_IS_DELETED);
        all.add(MirrorDefinition.COLUMN_OCCURRED_AT);
        all.add(MirrorDefinition.COLUMN_AGGREGATE_VERSION);
        String cols = all.stream().map(SqlTexts::quote).collect(Collectors.joining(", "));
        List<String> updated = new ArrayList<>(names);
        updated.add(MirrorDefinition.COLUMN_IS_DELETED);
        updated.add(MirrorDefinition.COLUMN_OCCURRED_AT);
        return "INSERT INTO " + SqlTexts.quote(table) + " (" + cols + ", " + MirrorDefinition.COLUMN_SYNCED_TIME
                + ") VALUES (" + SqlTexts.placeholders(all.size()) + ", " + NOW_MILLIS_EXPR + ")"
                + " ON DUPLICATE KEY UPDATE " + updatesIfNotStale(updated);
    }

    private String buildDeleteSql(String table) {
        return "INSERT INTO " + SqlTexts.quote(table) + " (" + SqlTexts.quote(keyColumn)
                + ", " + MirrorDefinition.COLUMN_TENANT_ID + ", " + MirrorDefinition.COLUMN_IS_DELETED
                + ", " + MirrorDefinition.COLUMN_OCCURRED_AT + ", " + MirrorDefinition.COLUMN_AGGREGATE_VERSION
                + ", " + MirrorDefinition.COLUMN_SYNCED_TIME + ")"
                + " VALUES (?, ?, " + BusConstants.DELETED + ", ?, ?, " + NOW_MILLIS_EXPR
                + ") ON DUPLICATE KEY UPDATE "
                + updatesIfNotStale(List.of(MirrorDefinition.COLUMN_IS_DELETED, MirrorDefinition.COLUMN_OCCURRED_AT));
    }

    /** MySQL 从左到右赋值，后面的列会读到前面的新值，所以 aggregate_version 必须最后更新。 */
    private static String updatesIfNotStale(List<String> names) {
        List<String> updates = new ArrayList<>();
        for (String name : names) {
            String column = SqlTexts.quote(name);
            updates.add(column + " = CASE WHEN " + VERSION_CONDITION + " THEN VALUES(" + column + ") ELSE "
                    + column + " END");
        }
        String version = SqlTexts.quote(MirrorDefinition.COLUMN_AGGREGATE_VERSION);
        updates.add(MirrorDefinition.COLUMN_SYNCED_TIME + " = CASE WHEN " + VERSION_CONDITION + " THEN "
                + NOW_MILLIS_EXPR + " ELSE " + MirrorDefinition.COLUMN_SYNCED_TIME + " END");
        updates.add(MirrorDefinition.COLUMN_AGGREGATE_VERSION + " = CASE WHEN " + VERSION_CONDITION
                + " THEN VALUES(" + version + ") ELSE " + MirrorDefinition.COLUMN_AGGREGATE_VERSION + " END");
        return String.join(", ", updates);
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
