package com.datasync.consumer.mirror;

import com.datasync.common.envelope.EnvelopeCodec;
import com.datasync.common.support.BusConstants;
import com.datasync.common.support.SqlTexts;
import com.datasync.consumer.change.Change;

import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.List;

/**
 * 消费端事件留痕写入器：每条投递一行，默认写入 {@code bus_consumer_event_log}。
 *
 * <p>镜像表只保留每个聚合的最新态，中间版本会被覆盖；本表逐条记录消息内容与来源位置，
 * 保证投递过的每条消息在消费端都有痕迹、不丢失。写入使用 {@code INSERT IGNORE}：
 * {@code event_id} 为主键，重投与重放（at-least-once）不会产生重复行。
 * 事件留痕与镜像写入在同一个数据库事务内执行（见 {@link JdbcChangeWriter}），
 * 任一步失败整批回滚、位点不前进，由消费重试补齐。</p>
 *
 * <p>默认按 {@code META-INF/data-sync-consumer/consumer-event-log.sql} 自动建表，
 * 表名可配 {@code data-sync.consumer.event-log.table}，由
 * {@code data-sync.consumer.event-log.enabled} 控制（默认开启）。</p>
 *
 * @author yuan686
 */
public class ConsumerEventLogWriter {

    /** 默认表名。 */
    public static final String DEFAULT_TABLE = "bus_consumer_event_log";
    /** 建表脚本 classpath。 */
    public static final String DDL_CLASSPATH = "META-INF/data-sync-consumer/consumer-event-log.sql";

    private static final String COLUMNS =
            "(`event_id`, `tenant_id`, `domain`, `aggregate_id`, `aggregate_version`, `op`, `source`,"
                    + " `is_deleted`, `payload_json`, `schema_version`, `trace_id`,"
                    + " `topic`, `kafka_partition`, `kafka_offset`)"
                    + " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";

    private final JdbcTemplate jdbcTemplate;
    private final String domain;
    private final String insertSql;

    public ConsumerEventLogWriter(JdbcTemplate jdbcTemplate, String table, String domain) {
        if (!SqlTexts.isIdentifier(table)) {
            throw new IllegalArgumentException("留痕表名只允许字母、数字、下划线，可带库名：" + table);
        }
        this.jdbcTemplate = jdbcTemplate;
        this.domain = domain;
        this.insertSql = "INSERT IGNORE INTO " + SqlTexts.quote(table) + " " + COLUMNS;
    }

    /**
     * 批量留痕。必须记录原始消息列表（含同批同聚合的中间版本），而不是折叠后的最新态。
     *
     * @param changes 本批解析出的全部变更
     */
    public void logBatch(List<? extends Change<?>> changes) {
        if (changes.isEmpty()) {
            return;
        }
        List<Object[]> rows = new ArrayList<>(changes.size());
        for (Change<?> change : changes) {
            rows.add(row(change));
        }
        jdbcTemplate.batchUpdate(insertSql, rows);
    }

    private Object[] row(Change<?> change) {
        Object[] values = new Object[14];
        int i = 0;
        values[i++] = change.getEventId();
        values[i++] = change.getTenantId();
        values[i++] = domain;
        values[i++] = change.getId();
        values[i++] = change.getAggregateVersion();
        values[i++] = change.getOp() == null ? null : change.getOp().name();
        values[i++] = change.getSource() == null ? null : change.getSource().name();
        values[i++] = change.isDeleted() ? BusConstants.DELETED : BusConstants.NOT_DELETED;
        values[i++] = change.getPayload() == null ? null : EnvelopeCodec.writePayload(change.getPayload());
        values[i++] = change.getSchemaVersion();
        values[i++] = change.getTraceId();
        values[i++] = change.getTopic();
        values[i++] = change.getPartition();
        values[i] = change.getOffset();
        return values;
    }
}
