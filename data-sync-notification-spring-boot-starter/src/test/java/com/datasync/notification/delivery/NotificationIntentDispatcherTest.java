package com.datasync.notification.delivery;

import com.datasync.notification.NotificationTestDatabase;
import com.datasync.notification.config.DataSyncNotificationProperties;
import com.datasync.notification.inbox.NotificationSchema;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 在真实 MySQL 上验证领取、租约围栏、结果分类和排序阻塞。
 */
class NotificationIntentDispatcherTest {

    private final DataSource dataSource = NotificationTestDatabase.open();
    private final JdbcTemplate jdbc = new JdbcTemplate(dataSource);
    private final NotificationIntentStore store = new NotificationIntentStore(dataSource);

    @BeforeEach
    void reset() {
        jdbc.execute("DROP TABLE IF EXISTS bus_notification_intent");
        NotificationSchema.update(dataSource, false, true);
    }

    @Test
    void successfulSendRecordsReceiptAndIsNotClaimedAgain() {
        insert("i-1", "sms", null, 0);
        ScriptedSender sender = new ScriptedSender("sms", false, DeliveryResult.delivered("receipt-1"));
        NotificationIntentDispatcher dispatcher = dispatcher(sender);

        assertThat(dispatcher.dispatchOnce()).isTrue();
        assertThat(status("i-1")).isEqualTo("SENT");
        assertThat(sender.tasks).extracting(NotificationTask::intentId).containsExactly("i-1");
        assertThat(dispatcher.dispatchOnce()).isFalse();
        assertThat(sender.tasks).hasSize(1);
        assertThat(jdbc.queryForObject("SELECT receipt FROM bus_notification_intent WHERE intent_id = 'i-1'",
                String.class)).isEqualTo("receipt-1");
    }

    @Test
    void thrownExceptionWithoutIdempotenceBecomesUnknownAndIsNeverResent() {
        insert("i-2", "sms", null, 0);
        ScriptedSender sender = new ScriptedSender("sms", false, new IllegalStateException("响应超时"));
        NotificationIntentDispatcher dispatcher = dispatcher(sender);

        dispatcher.dispatchOnce();
        assertThat(status("i-2")).isEqualTo("UNKNOWN");
        assertThat(dispatcher.dispatchOnce()).isFalse();
        assertThat(sender.tasks).hasSize(1);
    }

    @Test
    void retryableFailureUsesSameIntentIdAndIdempotentAmbiguityCanBeRetried() {
        insert("i-3", "push", null, 0);
        ScriptedSender sender = new ScriptedSender("push", true,
                DeliveryResult.retryable("连接被拒绝"), new IllegalStateException("读响应超时"),
                DeliveryResult.delivered("accepted"));
        NotificationIntentDispatcher dispatcher = dispatcher(sender);

        dispatcher.dispatchOnce();
        assertThat(status("i-3")).isEqualTo("RETRY_WAIT");
        dispatcher.dispatchOnce();
        assertThat(status("i-3")).isEqualTo("RETRY_WAIT");
        dispatcher.dispatchOnce();
        assertThat(status("i-3")).isEqualTo("SENT");
        assertThat(sender.tasks).extracting(NotificationTask::intentId).containsOnly("i-3");
    }

    @Test
    void failedPredecessorBlocksSameOrderingKeyUntilOperatorResolvesIt() {
        insert("order-1", "sms", "recipient-1", 0);
        insert("order-2", "sms", "recipient-1", 0);
        ScriptedSender sender = new ScriptedSender("sms", false,
                DeliveryResult.permanent("模板不存在"), DeliveryResult.delivered("ok"));
        NotificationIntentDispatcher dispatcher = dispatcher(sender);

        dispatcher.dispatchOnce();
        assertThat(status("order-1")).isEqualTo("FAILED");
        assertThat(dispatcher.dispatchOnce()).isFalse();
        assertThat(status("order-2")).isEqualTo("PENDING");

        assertThat(store.resolve("order-1")).isTrue();
        assertThat(status("order-1")).isEqualTo("RESOLVED");
        dispatcher.dispatchOnce();
        assertThat(status("order-2")).isEqualTo("SENT");
        assertThat(sender.tasks).extracting(NotificationTask::intentId).containsExactly("order-1", "order-2");
    }

    @Test
    void expiredInFlightWithNonIdempotentChannelBecomesUnknownWithoutCallingSender() {
        insert("i-4", "sms", null, 1);
        jdbc.update("UPDATE bus_notification_intent SET status='SENDING', claim_token='old', "
                + "lease_until=DATE_SUB(NOW(3), INTERVAL 1 SECOND) WHERE intent_id='i-4'");
        ScriptedSender sender = new ScriptedSender("sms", false, DeliveryResult.delivered("must-not-send"));

        assertThat(dispatcher(sender).dispatchOnce()).isFalse();
        assertThat(status("i-4")).isEqualTo("UNKNOWN");
        assertThat(sender.tasks).isEmpty();
    }

    @Test
    void missingChannelAdapterFailsVisiblyWithoutAffectingOtherKeys() {
        insert("i-5", "unknown-channel", null, 0);
        NotificationIntentDispatcher dispatcher = dispatcher(new ScriptedSender("sms", false, DeliveryResult.delivered("x")));

        dispatcher.dispatchOnce();
        assertThat(status("i-5")).isEqualTo("FAILED");
        assertThat(jdbc.queryForObject("SELECT result_message FROM bus_notification_intent WHERE intent_id='i-5'",
                String.class)).contains("未注册渠道适配器");
    }

    @Test
    void exhaustedAmbiguousIdempotentDeliveryRemainsUnknown() {
        insert("i-6", "push", null, 0);
        ScriptedSender sender = new ScriptedSender("push", true, DeliveryResult.unknown("响应丢失"),
                DeliveryResult.unknown("响应仍丢失"), DeliveryResult.unknown("最后一次仍未知"));
        NotificationIntentDispatcher dispatcher = dispatcher(sender);

        dispatcher.dispatchOnce();
        assertThat(status("i-6")).isEqualTo("RETRY_WAIT");
        dispatcher.dispatchOnce();
        assertThat(status("i-6")).isEqualTo("RETRY_WAIT");
        dispatcher.dispatchOnce();

        assertThat(status("i-6")).isEqualTo("UNKNOWN");
        assertThat(sender.tasks).hasSize(3);
        assertThat(dispatcher.dispatchOnce()).isFalse();
    }

    @Test
    void expiredIdempotentLeaseAtAttemptLimitRemainsUnknown() {
        insert("i-7", "push", null, 3);
        jdbc.update("UPDATE bus_notification_intent SET status='SENDING', claim_token='old', "
                + "lease_until=DATE_SUB(NOW(3), INTERVAL 1 SECOND) WHERE intent_id='i-7'");
        ScriptedSender sender = new ScriptedSender("push", true, DeliveryResult.delivered("must-not-send"));

        assertThat(dispatcher(sender).dispatchOnce()).isFalse();
        assertThat(status("i-7")).isEqualTo("UNKNOWN");
        assertThat(sender.tasks).isEmpty();
    }

    @Test
    void loweringAttemptBudgetDoesNotLeaveOldRetryRowsOrTheirOrderingKeysStuck() {
        insert("i-8", "push", "recipient-8", 5);
        insert("i-9", "sms", null, 5);
        jdbc.update("UPDATE bus_notification_intent SET status='RETRY_WAIT' WHERE intent_id='i-8'");
        jdbc.update("UPDATE bus_notification_intent SET status='RETRY_WAIT' WHERE intent_id='i-9'");
        ScriptedSender push = new ScriptedSender("push", true, DeliveryResult.delivered("unexpected"));
        ScriptedSender sms = new ScriptedSender("sms", false, DeliveryResult.delivered("unexpected"));

        assertThat(dispatcher(push, sms).dispatchOnce()).isFalse();

        assertThat(status("i-8")).isEqualTo("UNKNOWN");
        assertThat(status("i-9")).isEqualTo("FAILED");
        assertThat(push.tasks).isEmpty();
        assertThat(sms.tasks).isEmpty();
    }

    @Test
    void loweringBudgetConvergesMoreExhaustedRowsThanOneBatch() {
        for (int i = 1; i <= 150; i++) {
            insert("i-b-" + i, "sms", null, 5);
        }
        jdbc.update("UPDATE bus_notification_intent SET status='RETRY_WAIT'");
        ScriptedSender sms = new ScriptedSender("sms", false, DeliveryResult.delivered("unused"));

        assertThat(dispatcher(sms).dispatchOnce()).isFalse();

        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_notification_intent WHERE status = 'RETRY_WAIT'", Integer.class)).isZero();
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_notification_intent WHERE status = 'FAILED'", Integer.class)).isEqualTo(150);
        assertThat(sms.tasks).isEmpty();
    }

    @Test
    void senderChannelLengthMustMatchStoredActionChannel() {
        NotificationSender tooLong = new ScriptedSender("x".repeat(65), false,
                DeliveryResult.delivered("unused"));

        assertThatThrownBy(() -> dispatcher(tooLong))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("长度不能超过 64");
    }

    private NotificationIntentDispatcher dispatcher(NotificationSender... senders) {
        DataSyncNotificationProperties.Dispatch config = new DataSyncNotificationProperties.Dispatch();
        config.setRetryBaseDelay(Duration.ZERO);
        config.setRetryMaxDelay(Duration.ZERO);
        config.setMaxAttempts(3);
        return new NotificationIntentDispatcher(config, store, List.of(senders));
    }

    private void insert(String intentId, String channel, String orderingKey, int attempts) {
        jdbc.update("""
                        INSERT INTO bus_notification_intent
                            (intent_id, subscriber, domain, event_id, action_key, channel, ordering_key,
                             payload_json, status, attempts)
                        VALUES (?, 'sub', 'domain', ?, ?, ?, ?, JSON_OBJECT('text', 'hi'), 'PENDING', ?)
                        """, intentId, "event-" + intentId, "action-" + intentId, channel, orderingKey, attempts);
    }

    private String status(String intentId) {
        return store.status(intentId);
    }

    private static final class ScriptedSender implements NotificationSender {

        private final String channel;
        private final boolean idempotent;
        private final Deque<Object> outcomes;
        private final List<NotificationTask> tasks = new ArrayList<>();

        private ScriptedSender(String channel, boolean idempotent, Object... outcomes) {
            this.channel = channel;
            this.idempotent = idempotent;
            this.outcomes = new ArrayDeque<>(List.of(outcomes));
        }

        @Override
        public String channel() {
            return channel;
        }

        @Override
        public boolean supportsIdempotentRetry() {
            return idempotent;
        }

        @Override
        public DeliveryResult send(NotificationTask task) {
            tasks.add(task);
            Object outcome = outcomes.removeFirst();
            if (outcome instanceof RuntimeException failure) {
                throw failure;
            }
            return (DeliveryResult) outcome;
        }
    }
}
