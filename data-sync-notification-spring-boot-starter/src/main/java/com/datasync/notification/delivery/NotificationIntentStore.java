package com.datasync.notification.delivery;

import com.datasync.common.support.Batches;
import com.datasync.common.support.BusConstants;
import com.datasync.common.support.SqlTexts;
import com.datasync.common.support.Texts;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * 通知意图的状态机与领取。时间比较全部使用数据库时钟；投递和完成都校验租约 token。
 */
public final class NotificationIntentStore {

    private static final int MESSAGE_LIMIT = BusConstants.MAX_ERROR_LENGTH;
    private static final int RECEIPT_LIMIT = 255;
    private static final int IN_CHUNK = BusConstants.CHUNK_SIZE;
    private static final int RECOVER_LIMIT = 100;
    private static final long NANOS_PER_MICROSECOND = 1_000L;
    private static final long MICROS_PER_MILLI = 1_000L;

    private static final RowMapper<Claim> CLAIM_MAPPER = (rs, row) -> new Claim(rs.getLong("id"),
            rs.getString("intent_id"), rs.getString("channel"), rs.getString("ordering_key"),
            rs.getString("payload_json"), rs.getInt("attempts"), null);

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;

    public NotificationIntentStore(DataSource dataSource) {
        this.jdbc = new JdbcTemplate(dataSource);
        this.transaction = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    }

    /**
     * 回收发送中崩溃或失租的任务。渠道有幂等重试承诺才重新排队，否则只能标记结果不明。
     */
    public void recoverExpired(Set<String> idempotentChannels, int maxAttempts) {
        transaction.executeWithoutResult(status -> {
            List<Claim> expired = jdbc.query("""
                    SELECT id, intent_id, channel, ordering_key, payload_json, attempts
                    FROM bus_notification_intent
                    WHERE status = ? AND lease_until < NOW(3)
                    ORDER BY id LIMIT %d FOR UPDATE SKIP LOCKED
                    """.formatted(RECOVER_LIMIT), CLAIM_MAPPER, NotificationIntentStatus.SENDING.name());
            List<Long> retryIds = new ArrayList<>();
            List<Long> exhaustedIds = new ArrayList<>();
            List<Long> unknownIds = new ArrayList<>();
            for (Claim row : expired) {
                if (idempotentChannels.contains(row.channel()) && row.attempts() < maxAttempts) {
                    retryIds.add(row.id());
                } else if (idempotentChannels.contains(row.channel())) {
                    exhaustedIds.add(row.id());
                } else {
                    unknownIds.add(row.id());
                }
            }
            markExpired(retryIds, NotificationIntentStatus.RETRY_WAIT, "发送租约过期，渠道支持幂等重发，重新排队");
            markExpired(exhaustedIds, NotificationIntentStatus.UNKNOWN, "发送租约过期，重试预算已耗尽且无法确认最后一次是否已受理");
            markExpired(unknownIds, NotificationIntentStatus.UNKNOWN, "发送租约过期，无法确认渠道是否已受理");
        });
    }

    /** 按状态分组批量回收过期租约，IN 参数分批且全部使用占位符绑定。 */
    private void markExpired(List<Long> ids, NotificationIntentStatus status, String reason) {
        Batches.forEachChunk(ids, IN_CHUNK, chunk -> {
            String marks = SqlTexts.placeholders(chunk.size());
            List<Object> args = new ArrayList<>(chunk.size() + 5);
            args.add(status.name());
            args.add(status.name());
            args.add(NotificationIntentStatus.RETRY_WAIT.name());
            args.add(reason);
            args.add(NotificationIntentStatus.SENDING.name());
            args.addAll(chunk);
            jdbc.update("""
                    UPDATE bus_notification_intent
                    SET status = ?, next_attempt_time = CASE WHEN ? = ? THEN NOW(3)
                        ELSE next_attempt_time END, claim_token = NULL, lease_until = NULL,
                        result_message = ?, updated_time = NOW(3)
                    WHERE status = ? AND lease_until < NOW(3) AND id IN (%s)
                    """.formatted(marks), args.toArray());
        });
    }

    /**
     * 调低 max-attempts 后收敛历史等待行，避免永远留在 RETRY_WAIT 并阻塞排序键。
     * 幂等渠道可能上一轮结果不明，按 UNKNOWN 保守处理；其余确认可重试的失败标为 FAILED。
     */
    public void expireExhausted(Set<String> idempotentChannels, int maxAttempts) {
        if (!idempotentChannels.isEmpty()) {
            String marks = SqlTexts.placeholders(idempotentChannels.size());
            List<Object> args = new ArrayList<>();
            args.add(NotificationIntentStatus.UNKNOWN.name());
            args.add("当前 max-attempts=" + maxAttempts + "，不再自动发送；最后一次渠道结果按未知保留");
            args.add(NotificationIntentStatus.RETRY_WAIT.name());
            args.add(maxAttempts);
            args.addAll(idempotentChannels);
            jdbc.update("""
                    UPDATE bus_notification_intent
                    SET status = ?, result_message = ?, updated_time = NOW(3)
                    WHERE status = ? AND attempts >= ? AND channel IN (%s)
                    """.formatted(marks), args.toArray());
        }
        jdbc.update("""
                UPDATE bus_notification_intent
                SET status = ?, result_message = ?, updated_time = NOW(3)
                WHERE status = ? AND attempts >= ?
                """, NotificationIntentStatus.FAILED.name(),
                "当前 max-attempts=" + maxAttempts + "，重试预算已耗尽，不再自动发送",
                NotificationIntentStatus.RETRY_WAIT.name(), maxAttempts);
    }

    /**
     * 领取一条已到期待发通知。有排序键时，只允许该订阅、渠道和排序键下最老的非终态动作执行；
     * 前序失败或不明会阻挡后续，直到人工取消或确认。
     */
    public Claim claim(int maxAttempts, Duration lease) {
        return transaction.execute(status -> {
            // 同排序键前序未完成动作用自连接反连接过滤，避免 WHERE 中嵌套子查询；
            // 领取由 idx_bus_notification_claim 与 idx_bus_notification_order 限定在到期且有界的前若干行，LIMIT 1 封顶。
            List<Claim> rows = jdbc.query("""
                    SELECT i.id, i.intent_id, i.channel, i.ordering_key, i.payload_json, i.attempts
                    FROM bus_notification_intent i
                    LEFT JOIN bus_notification_intent p
                      ON p.subscriber = i.subscriber
                     AND p.channel = i.channel
                     AND p.ordering_key = i.ordering_key
                     AND p.id < i.id
                     AND p.status NOT IN (?, ?, ?)
                    WHERE i.status IN (?, ?)
                      AND i.next_attempt_time <= NOW(3)
                      AND i.attempts < ?
                      AND p.id IS NULL
                    ORDER BY i.next_attempt_time, i.id
                    LIMIT 1 FOR UPDATE OF i SKIP LOCKED
                    """, CLAIM_MAPPER,
                    NotificationIntentStatus.SENT.name(), NotificationIntentStatus.CANCELLED.name(),
                    NotificationIntentStatus.RESOLVED.name(), NotificationIntentStatus.PENDING.name(),
                    NotificationIntentStatus.RETRY_WAIT.name(), maxAttempts);
            if (rows.isEmpty()) {
                return null;
            }
            Claim current = rows.get(0);
            String token = UUID.randomUUID().toString();
            int attempts = current.attempts() + 1;
            jdbc.update("""
                    UPDATE bus_notification_intent
                    SET status = ?, attempts = ?, claim_token = ?, updated_time = NOW(3),
                        lease_until = DATE_ADD(NOW(3), INTERVAL ? MICROSECOND)
                    WHERE id = ? AND status IN (?, ?)
                    """, NotificationIntentStatus.SENDING.name(), attempts, token,
                    lease.toNanos() / NANOS_PER_MICROSECOND, current.id(),
                    NotificationIntentStatus.PENDING.name(), NotificationIntentStatus.RETRY_WAIT.name());
            return new Claim(current.id(), current.intentId(), current.channel(), current.orderingKey(),
                    current.payloadJson(), attempts, token);
        });
    }

    /**
     * 按领取令牌将通知意图置为已发送并记录回执
     * @param claim 已领取的通知意图
     * @param receipt 外部渠道回执
     * @return 状态更新是否命中一行
     */
    public boolean delivered(Claim claim, String receipt) {
        return update("""
                UPDATE bus_notification_intent
                SET status = ?, receipt = ?, result_message = NULL, sent_time = NOW(3),
                    claim_token = NULL, lease_until = NULL, updated_time = NOW(3)
                WHERE id = ? AND status = ? AND claim_token = ?
                """, NotificationIntentStatus.SENT.name(), Texts.truncate(receipt, RECEIPT_LIMIT),
                claim.id(), NotificationIntentStatus.SENDING.name(), claim.token());
    }

    /**
     * 按领取令牌将通知意图置为等待重试并设置下次尝试时间
     * @param claim 已领取的通知意图
     * @param delayMs 延迟毫秒数
     * @param reason 失败或未知原因
     * @return 状态更新是否命中一行
     */
    public boolean retryLater(Claim claim, long delayMs, String reason) {
        return update("""
                UPDATE bus_notification_intent
                SET status = ?, next_attempt_time = DATE_ADD(NOW(3), INTERVAL ? MICROSECOND),
                    claim_token = NULL, lease_until = NULL, result_message = ?, updated_time = NOW(3)
                WHERE id = ? AND status = ? AND claim_token = ?
                """, NotificationIntentStatus.RETRY_WAIT.name(), Math.max(0, delayMs) * MICROS_PER_MILLI,
                Texts.truncate(reason, MESSAGE_LIMIT), claim.id(), NotificationIntentStatus.SENDING.name(),
                claim.token());
    }

    /**
     * 按领取令牌将通知意图置为失败并保存失败原因
     * @param claim 已领取的通知意图
     * @param reason 失败或未知原因
     * @return 状态更新是否命中一行
     */
    public boolean failed(Claim claim, String reason) {
        return update("""
                UPDATE bus_notification_intent
                SET status = ?, result_message = ?, claim_token = NULL, lease_until = NULL,
                    updated_time = NOW(3)
                WHERE id = ? AND status = ? AND claim_token = ?
                """, NotificationIntentStatus.FAILED.name(), Texts.truncate(reason, MESSAGE_LIMIT),
                claim.id(), NotificationIntentStatus.SENDING.name(), claim.token());
    }

    /**
     * 按领取令牌将通知意图置为结果未知并保存原因
     * @param claim 已领取的通知意图
     * @param reason 失败或未知原因
     * @return 状态更新是否命中一行
     */
    public boolean unknown(Claim claim, String reason) {
        return update("""
                UPDATE bus_notification_intent
                SET status = ?, result_message = ?, claim_token = NULL, lease_until = NULL,
                    updated_time = NOW(3)
                WHERE id = ? AND status = ? AND claim_token = ?
                """, NotificationIntentStatus.UNKNOWN.name(), Texts.truncate(reason, MESSAGE_LIMIT),
                claim.id(), NotificationIntentStatus.SENDING.name(), claim.token());
    }

    /**
     * 人工确认失败或结果不明的通知不再发送，并释放同一排序键的后续动作。
     */
    public boolean resolve(String intentId) {
        return update("""
                UPDATE bus_notification_intent
                SET status = ?, updated_time = NOW(3)
                WHERE intent_id = ? AND status IN (?, ?)
                """, NotificationIntentStatus.RESOLVED.name(), intentId,
                NotificationIntentStatus.FAILED.name(), NotificationIntentStatus.UNKNOWN.name());
    }

    /**
     * 取消尚未在发送中的动作。取消不会发送消息。
     */
    public boolean cancel(String intentId) {
        return update("""
                UPDATE bus_notification_intent
                SET status = ?, updated_time = NOW(3)
                WHERE intent_id = ? AND status IN (?, ?, ?)
                """, NotificationIntentStatus.CANCELLED.name(), intentId,
                NotificationIntentStatus.PENDING.name(), NotificationIntentStatus.RETRY_WAIT.name(),
                NotificationIntentStatus.FAILED.name());
    }

    /**
     * 查询指定通知意图的当前状态
     * @param intentId 通知意图业务主键
     */
    public String status(String intentId) {
        List<String> values = jdbc.queryForList(
                "SELECT status FROM bus_notification_intent WHERE intent_id = ?", String.class, intentId);
        return values.isEmpty() ? null : values.get(0);
    }

    private boolean update(String sql, Object... args) {
        return jdbc.update(sql, args) == 1;
    }

    /**
     * 已领取的通知任务。
     *
     * @param id 数据库主键
     * @param intentId 对外稳定意图 ID
     * @param channel 渠道
     * @param orderingKey 顺序键
     * @param payloadJson 内容
     * @param attempts 已尝试次数
     * @param token 本次租约 token；未领取时为空
     */
    public record Claim(long id, String intentId, String channel, String orderingKey,
                        String payloadJson, int attempts, String token) {
    }
}
