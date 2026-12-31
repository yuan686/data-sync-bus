package com.datasync.notification.delivery;

import com.datasync.common.support.BusConstants;
import com.datasync.common.support.SqlTexts;
import com.datasync.common.support.Texts;
import com.datasync.common.support.XmlSql;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.CannotAcquireLockException;
import org.springframework.dao.DeadlockLoserDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * 通知意图的状态机与领取。SQL 集中在 {@code intent-sql.xml}；时间比较全部使用数据库时钟；
 * 投递和完成都校验租约 token。
 */
public final class NotificationIntentStore {

    private static final Logger log = LoggerFactory.getLogger(NotificationIntentStore.class);
    private static final Map<String, String> SQL =
            XmlSql.load("META-INF/data-sync-notification/intent-sql.xml");
    private static final int MESSAGE_LIMIT = BusConstants.MAX_ERROR_LENGTH;
    private static final int RECEIPT_LIMIT = 255;
    private static final int RECOVER_LIMIT = 100;
    private static final int DEADLOCK_MAX_ATTEMPTS = 3;
    private static final long MICROS_PER_MILLI = 1_000L;
    /** 单次租约/延迟上限（1 天），避免 DATE_ADD 与微秒换算溢出。 */
    static final long MAX_DURATION_MS = 86_400_000L;

    private static final RowMapper<Claim> CLAIM_MAPPER = (rs, row) -> new Claim(rs.getLong("id"),
            rs.getString("intent_id"), rs.getString("channel"), rs.getString("ordering_key"),
            rs.getString("payload_json"), rs.getInt("attempts"), null);

    private final JdbcTemplate jdbc;

    public NotificationIntentStore(DataSource dataSource) {
        this.jdbc = new JdbcTemplate(dataSource);
    }

    /**
     * 回收发送中崩溃或失租的任务。渠道有幂等重试承诺才重新排队，否则只能标记结果不明。
     * 分类条件直接写入单条 UPDATE 的 CASE，避免先查询再按 id 分批循环更新。
     */
    public void recoverExpired(Set<String> idempotentChannels, int maxAttempts) {
        String idempotent = idempotentClause(idempotentChannels);
        List<Object> args = new ArrayList<>();
        appendChannels(args, idempotentChannels);
        args.add(maxAttempts);
        args.add(NotificationIntentStatus.RETRY_WAIT.name());
        args.add(NotificationIntentStatus.UNKNOWN.name());
        appendChannels(args, idempotentChannels);
        args.add(maxAttempts);
        appendChannels(args, idempotentChannels);
        args.add(maxAttempts);
        args.add("发送租约过期，渠道支持幂等重发，重新排队");
        appendChannels(args, idempotentChannels);
        args.add("发送租约过期，重试预算已耗尽且无法确认最后一次是否已受理");
        args.add("发送租约过期，无法确认渠道是否已受理");
        args.add(NotificationIntentStatus.SENDING.name());
        updateWithRetry(String.format(SQL.get("recoverExpired"), idempotent, RECOVER_LIMIT), args.toArray());
    }

    private static String idempotentClause(Set<String> idempotentChannels) {
        return idempotentChannels.isEmpty()
                ? "1 = 0" : "channel IN (" + SqlTexts.placeholders(idempotentChannels.size()) + ")";
    }

    private static void appendChannels(List<Object> args, Set<String> idempotentChannels) {
        if (!idempotentChannels.isEmpty()) {
            args.addAll(idempotentChannels);
        }
    }

    /**
     * 调低 max-attempts 后收敛历史等待行，避免永远留在 RETRY_WAIT 并阻塞排序键。
     * 幂等渠道可能上一轮结果不明，按 UNKNOWN 保守处理；其余确认可重试的失败标为 FAILED。
     *
     * <p>每轮按 {@code ORDER BY id LIMIT} 有界更新，避免大表上单条 UPDATE 长时间持锁；
     * 循环到不足一批为止。被更新的行离开 RETRY_WAIT 后不再命中 WHERE，行数单调递减，必然终止。</p>
     */
    public void expireExhausted(Set<String> idempotentChannels, int maxAttempts) {
        String idempotent = idempotentClause(idempotentChannels);
        List<Object> args = new ArrayList<>();
        appendChannels(args, idempotentChannels);
        args.add(NotificationIntentStatus.UNKNOWN.name());
        args.add(NotificationIntentStatus.FAILED.name());
        appendChannels(args, idempotentChannels);
        args.add("当前 max-attempts=" + maxAttempts + "，不再自动发送；最后一次渠道结果按未知保留");
        args.add("当前 max-attempts=" + maxAttempts + "，重试预算已耗尽，不再自动发送");
        args.add(NotificationIntentStatus.RETRY_WAIT.name());
        args.add(maxAttempts);
        String sql = String.format(SQL.get("expireExhausted"), idempotent, RECOVER_LIMIT);
        while (updateWithRetry(sql, args.toArray()) >= RECOVER_LIMIT) {
            log.info("通知意图耗尽行超过单批 {} 条，继续分批收敛", RECOVER_LIMIT);
        }
    }

    /**
     * 批量领取已到期待发的通知。一条反连接查询取多个排序键的队头，再逐条按
     * 状态与尝试次数 CAS 抢占；抢占失败的行说明已被并发实例领取，直接跳过不重查。
     * {@code limit = 1} 即退化为单条领取。
     *
     * <p>排序键语义：同 (subscriber, channel, ordering_key) 只有最老的非终态动作可领取，
     * 前序失败或不明会阻挡后续，直到人工取消或确认。</p>
     *
     * @param maxAttempts 单条最大尝试次数
     * @param lease 发送租约时长
     * @param limit 本次最多领取条数
     * @return 抢占成功的通知意图，按到期时间升序
     */
    public List<Claim> claimBatch(int maxAttempts, Duration lease, int limit) {
        List<Claim> rows = jdbc.query(String.format(SQL.get("claimBatch"), limit), CLAIM_MAPPER,
                NotificationIntentStatus.SENT.name(), NotificationIntentStatus.CANCELLED.name(),
                NotificationIntentStatus.RESOLVED.name(), NotificationIntentStatus.PENDING.name(),
                NotificationIntentStatus.RETRY_WAIT.name(), maxAttempts);
        List<Claim> claimed = new ArrayList<>(rows.size());
        for (Claim current : rows) {
            String token = UUID.randomUUID().toString();
            int attempts = current.attempts() + 1;
            int updated = updateWithRetry(SQL.get("markInflight"),
                    NotificationIntentStatus.SENDING.name(), attempts, token,
                    delayMicros(lease.toMillis()), current.id(),
                    NotificationIntentStatus.PENDING.name(), NotificationIntentStatus.RETRY_WAIT.name(),
                    current.attempts());
            if (updated == 1) {
                claimed.add(new Claim(current.id(), current.intentId(), current.channel(), current.orderingKey(),
                        current.payloadJson(), attempts, token));
            }
        }
        return claimed;
    }

    /**
     * 按领取令牌将通知意图置为已发送并记录回执
     * @param claim 已领取的通知意图
     * @param receipt 外部渠道回执
     * @return 状态更新是否命中一行
     */
    public boolean delivered(Claim claim, String receipt) {
        return update(SQL.get("delivered"), NotificationIntentStatus.SENT.name(),
                Texts.truncate(receipt, RECEIPT_LIMIT), claim.id(),
                NotificationIntentStatus.SENDING.name(), claim.token());
    }

    /**
     * 按领取令牌将通知意图置为等待重试并设置下次尝试时间
     * @param claim 已领取的通知意图
     * @param delayMs 延迟毫秒数
     * @param reason 失败或未知原因
     * @return 状态更新是否命中一行
     */
    public boolean retryLater(Claim claim, long delayMs, String reason) {
        return update(SQL.get("retryLater"), NotificationIntentStatus.RETRY_WAIT.name(),
                delayMicros(delayMs), Texts.truncate(reason, MESSAGE_LIMIT), claim.id(),
                NotificationIntentStatus.SENDING.name(), claim.token());
    }

    /**
     * 按领取令牌将通知意图置为失败并保存失败原因
     * @param claim 已领取的通知意图
     * @param reason 失败或未知原因
     * @return 状态更新是否命中一行
     */
    public boolean failed(Claim claim, String reason) {
        return update(SQL.get("failed"), NotificationIntentStatus.FAILED.name(),
                Texts.truncate(reason, MESSAGE_LIMIT), claim.id(),
                NotificationIntentStatus.SENDING.name(), claim.token());
    }

    /**
     * 按领取令牌将通知意图置为结果未知并保存原因
     * @param claim 已领取的通知意图
     * @param reason 失败或未知原因
     * @return 状态更新是否命中一行
     */
    public boolean unknown(Claim claim, String reason) {
        return update(SQL.get("unknown"), NotificationIntentStatus.UNKNOWN.name(),
                Texts.truncate(reason, MESSAGE_LIMIT), claim.id(),
                NotificationIntentStatus.SENDING.name(), claim.token());
    }

    /**
     * 人工确认失败或结果不明的通知不再发送，并释放同一排序键的后续动作。
     */
    public boolean resolve(String intentId) {
        return update(SQL.get("resolve"), NotificationIntentStatus.RESOLVED.name(), intentId,
                NotificationIntentStatus.FAILED.name(), NotificationIntentStatus.UNKNOWN.name());
    }

    /**
     * 取消尚未在发送中的动作。取消不会发送消息。
     */
    public boolean cancel(String intentId) {
        return update(SQL.get("cancel"), NotificationIntentStatus.CANCELLED.name(), intentId,
                NotificationIntentStatus.PENDING.name(), NotificationIntentStatus.RETRY_WAIT.name(),
                NotificationIntentStatus.FAILED.name());
    }

    /**
     * 查询指定通知意图的当前状态
     * @param intentId 通知意图业务主键
     */
    public String status(String intentId) {
        List<String> values = jdbc.queryForList(SQL.get("status"), String.class, intentId);
        return values.isEmpty() ? null : values.get(0);
    }

    /** 毫秒转微秒并夹在 [0, 1 天] 内，避免超大值导致 DATE_ADD 或乘法溢出。 */
    private static long delayMicros(long delayMs) {
        long bounded = Math.max(0L, Math.min(delayMs, MAX_DURATION_MS));
        return bounded * MICROS_PER_MILLI;
    }

    private boolean update(String sql, Object... args) {
        return updateWithRetry(sql, args) == 1;
    }

    /** 单条状态更新在并发回收/领取时可能被 InnoDB 选为死锁牺牲者；语句级原子回滚后做有界立即重试。 */
    private int updateWithRetry(String sql, Object... args) {
        for (int attempt = 1; ; attempt++) {
            try {
                return jdbc.update(sql, args);
            } catch (CannotAcquireLockException | DeadlockLoserDataAccessException e) {
                // Spring 6.x 对 MySQL 死锁(1213)与锁等待超时(1205)翻译为 CannotAcquireLockException，
                // 其余数据库死锁为 DeadlockLoserDataAccessException，只匹配单一子类会让重试失效。
                if (attempt >= DEADLOCK_MAX_ATTEMPTS) {
                    throw e;
                }
                log.warn("通知意图状态更新遇到锁冲突，立即重试 attempt={}", attempt);
            }
        }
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
