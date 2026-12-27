package com.datasync.notification.internal;

import com.datasync.common.EnvelopeCodec;
import com.datasync.notification.NotificationAction;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.util.List;

/**
 * 收件箱和通知意图的持久化。所有写入都加入调用方开启的本地事务。
 */
public final class NotificationInboxStore {

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;

    public NotificationInboxStore(DataSource dataSource) {
        this.jdbc = new JdbcTemplate(dataSource);
        this.transaction = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    }

    public TransactionTemplate transaction() {
        return transaction;
    }

    /**
     * 在当前事务中占用事件。唯一键冲突说明另一个事务已经接受该事件，本次不执行处理器。
     * 失败插入只影响该语句，不会使已开启的 MySQL 事务进入只能回滚的状态。
     */
    public boolean claim(String subscriber, String domain, String eventId) {
        try {
            jdbc.update("INSERT INTO bus_notification_inbox (subscriber, domain, event_id) VALUES (?, ?, ?)",
                    subscriber, domain, eventId);
            return true;
        } catch (DuplicateKeyException duplicate) {
            return false;
        }
    }

    public void enqueue(String subscriber, String domain, String eventId, List<PendingAction> actions) {
        for (PendingAction pending : actions) {
            NotificationAction action = pending.action();
            jdbc.update("""
                            INSERT INTO bus_notification_intent
                                (intent_id, subscriber, domain, event_id, action_key, channel,
                                 ordering_key, payload_json, status)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'PENDING')
                            """,
                    pending.intentId(), subscriber, domain, eventId, action.key(), action.channel(),
                    action.orderingKey(), EnvelopeCodec.writePayload(action.payload()));
        }
    }

    /**
     * 已分配稳定 ID、等待随事务写入的动作。
     *
     * @param intentId 稳定意图 ID
     * @param action 通知动作
     */
    public record PendingAction(String intentId, NotificationAction action) {
    }
}
