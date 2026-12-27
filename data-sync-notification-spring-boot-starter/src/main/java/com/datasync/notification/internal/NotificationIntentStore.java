package com.datasync.notification.internal;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * 通知意图的状态机与领取。时间比较全部使用数据库时钟；投递和完成都校验租约 token。
 */
public final class NotificationIntentStore {

    private static final int MESSAGE_LIMIT = 500;
    private static final int RECEIPT_LIMIT = 255;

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
                    WHERE status = 'SENDING' AND lease_until < NOW(3)
                    ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED
                    """, (rs, row) -> new Claim(rs.getLong("id"), rs.getString("intent_id"),
                    rs.getString("channel"), rs.getString("ordering_key"), rs.getString("payload_json"),
                    rs.getInt("attempts"), null));
            for (Claim row : expired) {
                if (idempotentChannels.contains(row.channel())) {
                    if (row.attempts() < maxAttempts) {
                        jdbc.update("""
                                UPDATE bus_notification_intent
                                SET status = 'RETRY_WAIT', next_attempt_time = NOW(3), claim_token = NULL,
                                    lease_until = NULL, result_message = ?, updated_time = NOW(3)
                                WHERE id = ? AND status = 'SENDING' AND lease_until < NOW(3)
                                """, "发送租约过期，渠道支持幂等重发，重新排队", row.id());
                    } else {
                        jdbc.update("""
                                UPDATE bus_notification_intent
                                SET status = 'UNKNOWN', claim_token = NULL, lease_until = NULL,
                                    result_message = ?, updated_time = NOW(3)
                                WHERE id = ? AND status = 'SENDING' AND lease_until < NOW(3)
                                """, "发送租约过期，重试预算已耗尽且无法确认最后一次是否已受理", row.id());
                    }
                } else {
                    jdbc.update("""
                            UPDATE bus_notification_intent
                            SET status = 'UNKNOWN', claim_token = NULL, lease_until = NULL,
                                result_message = ?, updated_time = NOW(3)
                            WHERE id = ? AND status = 'SENDING' AND lease_until < NOW(3)
                            """, "发送租约过期，无法确认渠道是否已受理", row.id());
                }
            }
        });
    }

    /**
     * 调低 max-attempts 后收敛历史等待行，避免永远留在 RETRY_WAIT 并阻塞排序键。
     * 幂等渠道可能上一轮结果不明，按 UNKNOWN 保守处理；其余确认可重试的失败标为 FAILED。
     */
    public void expireExhausted(Set<String> idempotentChannels, int maxAttempts) {
        if (!idempotentChannels.isEmpty()) {
            String marks = idempotentChannels.stream().map(channel -> "?").collect(Collectors.joining(", "));
            List<Object> args = new ArrayList<>();
            args.add("当前 max-attempts=" + maxAttempts + "，不再自动发送；最后一次渠道结果按未知保留");
            args.add(maxAttempts);
            args.addAll(idempotentChannels);
            jdbc.update("""
                    UPDATE bus_notification_intent
                    SET status = 'UNKNOWN', result_message = ?, updated_time = NOW(3)
                    WHERE status = 'RETRY_WAIT' AND attempts >= ? AND channel IN (%s)
                    """.formatted(marks), args.toArray());
        }
        jdbc.update("""
                UPDATE bus_notification_intent
                SET status = 'FAILED', result_message = ?, updated_time = NOW(3)
                WHERE status = 'RETRY_WAIT' AND attempts >= ?
                """, "当前 max-attempts=" + maxAttempts + "，重试预算已耗尽，不再自动发送", maxAttempts);
    }

    /**
     * 领取一条已到期待发通知。有排序键时，只允许该订阅、渠道和排序键下最老的非终态动作执行；
     * 前序失败或不明会阻挡后续，直到人工取消或确认。
     */
    public Claim claim(int maxAttempts, java.time.Duration lease) {
        return transaction.execute(status -> {
            List<Claim> rows = jdbc.query("""
                    SELECT i.id, i.intent_id, i.channel, i.ordering_key, i.payload_json, i.attempts
                    FROM bus_notification_intent i
                    WHERE i.status IN ('PENDING', 'RETRY_WAIT')
                      AND i.next_attempt_time <= NOW(3)
                      AND i.attempts < ?
                      AND (i.ordering_key IS NULL OR NOT EXISTS (
                          SELECT 1 FROM bus_notification_intent p
                          WHERE p.subscriber = i.subscriber AND p.channel = i.channel
                            AND p.ordering_key = i.ordering_key AND p.id < i.id
                            AND p.status NOT IN ('SENT', 'CANCELLED', 'RESOLVED')
                      ))
                    ORDER BY i.next_attempt_time, i.id
                    LIMIT 1 FOR UPDATE SKIP LOCKED
                    """, (rs, row) -> new Claim(rs.getLong("id"), rs.getString("intent_id"),
                    rs.getString("channel"), rs.getString("ordering_key"), rs.getString("payload_json"),
                    rs.getInt("attempts"), null), maxAttempts);
            if (rows.isEmpty()) {
                return null;
            }
            Claim current = rows.get(0);
            String token = UUID.randomUUID().toString();
            int attempts = current.attempts() + 1;
            jdbc.update("""
                    UPDATE bus_notification_intent
                    SET status = 'SENDING', attempts = ?, claim_token = ?, updated_time = NOW(3),
                        lease_until = DATE_ADD(NOW(3), INTERVAL ? MICROSECOND)
                    WHERE id = ? AND status IN ('PENDING', 'RETRY_WAIT')
                    """, attempts, token, lease.toNanos() / 1_000L, current.id());
            return new Claim(current.id(), current.intentId(), current.channel(), current.orderingKey(),
                    current.payloadJson(), attempts, token);
        });
    }

    public boolean delivered(Claim claim, String receipt) {
        return update("""
                UPDATE bus_notification_intent
                SET status = 'SENT', receipt = ?, result_message = NULL, sent_time = NOW(3),
                    claim_token = NULL, lease_until = NULL, updated_time = NOW(3)
                WHERE id = ? AND status = 'SENDING' AND claim_token = ?
                """, truncate(receipt, RECEIPT_LIMIT), claim.id(), claim.token());
    }

    public boolean retryLater(Claim claim, long delayMs, String reason) {
        return update("""
                UPDATE bus_notification_intent
                SET status = 'RETRY_WAIT', next_attempt_time = DATE_ADD(NOW(3), INTERVAL ? MICROSECOND),
                    claim_token = NULL, lease_until = NULL, result_message = ?, updated_time = NOW(3)
                WHERE id = ? AND status = 'SENDING' AND claim_token = ?
                """, Math.max(0, delayMs) * 1000, truncate(reason, MESSAGE_LIMIT), claim.id(), claim.token());
    }

    public boolean failed(Claim claim, String reason) {
        return update("""
                UPDATE bus_notification_intent
                SET status = 'FAILED', result_message = ?, claim_token = NULL, lease_until = NULL,
                    updated_time = NOW(3)
                WHERE id = ? AND status = 'SENDING' AND claim_token = ?
                """, truncate(reason, MESSAGE_LIMIT), claim.id(), claim.token());
    }

    public boolean unknown(Claim claim, String reason) {
        return update("""
                UPDATE bus_notification_intent
                SET status = 'UNKNOWN', result_message = ?, claim_token = NULL, lease_until = NULL,
                    updated_time = NOW(3)
                WHERE id = ? AND status = 'SENDING' AND claim_token = ?
                """, truncate(reason, MESSAGE_LIMIT), claim.id(), claim.token());
    }

    /**
     * 人工确认失败或结果不明的通知不再发送，并释放同一排序键的后续动作。
     */
    public boolean resolve(String intentId) {
        return update("""
                UPDATE bus_notification_intent
                SET status = 'RESOLVED', updated_time = NOW(3)
                WHERE intent_id = ? AND status IN ('FAILED', 'UNKNOWN')
                """, intentId);
    }

    /**
     * 取消尚未在发送中的动作。取消不会发送消息。
     */
    public boolean cancel(String intentId) {
        return update("""
                UPDATE bus_notification_intent
                SET status = 'CANCELLED', updated_time = NOW(3)
                WHERE intent_id = ? AND status IN ('PENDING', 'RETRY_WAIT', 'FAILED')
                """, intentId);
    }

    public String status(String intentId) {
        List<String> values = jdbc.queryForList(
                "SELECT status FROM bus_notification_intent WHERE intent_id = ?", String.class, intentId);
        return values.isEmpty() ? null : values.get(0);
    }

    private boolean update(String sql, Object... args) {
        return jdbc.update(sql, args) == 1;
    }

    private static String truncate(String value, int limit) {
        if (value == null) {
            return null;
        }
        return value.length() <= limit ? value : value.substring(0, limit);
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
