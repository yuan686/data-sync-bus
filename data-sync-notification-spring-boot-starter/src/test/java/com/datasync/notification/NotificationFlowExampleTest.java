package com.datasync.notification;

import com.datasync.common.domain.DomainKey;
import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.envelope.Operation;
import com.datasync.consumer.change.Change;
import com.datasync.notification.config.DataSyncNotificationProperties;
import com.datasync.notification.delivery.DeliveryResult;
import com.datasync.notification.delivery.NotificationIntentDispatcher;
import com.datasync.notification.delivery.NotificationIntentStore;
import com.datasync.notification.delivery.NotificationSender;
import com.datasync.notification.delivery.NotificationTask;
import com.datasync.notification.handler.NotificationAction;
import com.datasync.notification.handler.NotificationActions;
import com.datasync.notification.handler.NotificationHandler;
import com.datasync.notification.handler.NotificationSubscription;
import com.datasync.notification.inbox.NotificationEventProcessor;
import com.datasync.notification.inbox.NotificationInboxStore;
import com.datasync.notification.inbox.NotificationSchema;
import com.datasync.notification.runtime.NotificationService;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MySQL 示例：业务写入、收件箱和两个通知动作一起提交，重复事件只处理一次，
 * 外部渠道可重试失败不会重复执行业务代码，成功后可通过 {@link NotificationService} 查询。
 */
@SuppressWarnings({"rawtypes", "unchecked"})
class NotificationFlowExampleTest {

    private static final DomainKey<Map> DOMAIN = DomainKey.of("example-order", Map.class);
    private static final String SUBSCRIBER = "example-order-notify";

    private final DataSource dataSource = NotificationTestDatabase.open();
    private final JdbcTemplate jdbc = new JdbcTemplate(dataSource);

    @BeforeEach
    void resetSchema() {
        jdbc.execute("DROP TABLE IF EXISTS bus_notification_intent, bus_notification_inbox, notification_example_notice");
        jdbc.execute("CREATE TABLE notification_example_notice ("
                + "event_id VARCHAR(128) PRIMARY KEY, body VARCHAR(255) NOT NULL)");
        NotificationSchema.update(dataSource, true, true);
    }

    @Test
    void localNoticeAndExternalActionsCommitAtomicallyAndExternalRetryDoesNotRepeatBusinessCode() {
        NotificationInboxStore inbox = new NotificationInboxStore(dataSource);
        NotificationIntentStore intents = new NotificationIntentStore(dataSource);
        RecordingSender sms = new RecordingSender("sms", true,
                DeliveryResult.retryable("示例：短信网关暂时拒绝"), DeliveryResult.delivered("sms-receipt"));
        RecordingSender push = new RecordingSender("push", false, DeliveryResult.delivered("push-receipt"));
        List<String> returnedIntentIds = new ArrayList<>();

        NotificationEventProcessor<Map> processor = new NotificationEventProcessor<>(inbox,
                notificationHandler(returnedIntentIds), false, true);
        Change<Map> event = event("example-event-1");

        processor.upsertBatch(List.of(event));
        processor.upsertBatch(List.of(event));

        assertEquals(1, count("notification_example_notice"), "收件箱应阻止重复事件再次写业务通知");
        assertEquals(1, count("bus_notification_inbox"));
        assertEquals(2, count("bus_notification_intent"), "一条短信和一个推送应进入独立的发送队列");
        assertEquals(1, returnedIntentIds.size(), "处理器应能在事务内取得稳定的短信意图 ID");

        DataSyncNotificationProperties.Dispatch config = new DataSyncNotificationProperties.Dispatch();
        config.setRetryBaseDelay(Duration.ZERO);
        config.setRetryMaxDelay(Duration.ZERO);
        config.setMaxAttempts(3);
        NotificationIntentDispatcher dispatcher = new NotificationIntentDispatcher(config, intents, List.of(sms, push));

        assertTrue(dispatcher.dispatchOnce());
        assertEquals("RETRY_WAIT", status("owner-sms"));
        assertTrue(dispatcher.dispatchOnce(), "其他到期动作可先于重试动作发送");
        assertTrue(dispatcher.dispatchOnce(), "重试动作重新到期后再次被领取");
        assertEquals("SENT", status("owner-sms"));
        assertEquals("SENT", status("warehouse-push"));
        assertFalse(dispatcher.dispatchOnce());

        assertEquals(2, sms.tasks.size(), "可重试发送失败应复用同一意图 ID");
        assertEquals(sms.tasks.get(0).intentId(), sms.tasks.get(1).intentId());
        assertEquals(1, push.tasks.size());
        assertEquals(1, count("notification_example_notice"), "渠道失败和重试期间业务代码不应再次执行");

        NotificationService service = new NotificationService(intents);
        String smsIntentId = returnedIntentIds.get(0);
        assertEquals(smsIntentId, sms.tasks.get(0).intentId());
        assertEquals("SENT", service.status(smsIntentId));
    }

    private NotificationHandler<Map> notificationHandler(List<String> returnedIntentIds) {
        NotificationSubscription<Map> subscription = NotificationSubscription.of(SUBSCRIBER, DOMAIN);
        return new NotificationHandler<>() {
            @Override
            public NotificationSubscription<Map> subscription() {
                return subscription;
            }

            @Override
            public void handle(Change<Map> event, NotificationActions actions) {
                jdbc.update("INSERT INTO notification_example_notice (event_id, body) VALUES (?, ?)",
                        event.getEventId(), "订单 " + event.getId() + " 已创建");
                returnedIntentIds.add(actions.enqueue(
                        new NotificationAction("owner-sms", "sms", "recipient:1001", Map.of("amount", 10))));
                actions.enqueue(NotificationAction.of("warehouse-push", "push", Map.of("amount", 10)));
            }
        };
    }

    private Change<Map> event(String eventId) {
        MessageEnvelope<Map> envelope = MessageEnvelope.<Map>builder()
                .eventId(eventId).domain(DOMAIN.name()).schemaVersion(2).tenantId(1L)
                .aggregateId("1001").aggregateVersion(1).op(Operation.CREATE).source(ChangeSource.CHANGE)
                .payload(Map.of("amount", 10)).build();
        return Change.of(envelope, Map::of, payload -> 0);
    }

    private String status(String actionKey) {
        String intentId = jdbc.queryForObject(
                "SELECT intent_id FROM bus_notification_intent WHERE action_key = ?", String.class, actionKey);
        return new NotificationService(new NotificationIntentStore(dataSource)).status(intentId);
    }

    private int count(String table) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class);
    }

    private static final class RecordingSender implements NotificationSender {

        private final String channel;
        private final boolean idempotent;
        private final List<Object> outcomes;
        private final List<NotificationTask> tasks = new ArrayList<>();

        private RecordingSender(String channel, boolean idempotent, DeliveryResult... outcomes) {
            this.channel = channel;
            this.idempotent = idempotent;
            this.outcomes = new ArrayList<>(List.of(outcomes));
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
            Object outcome = outcomes.get(tasks.size() - 1);
            if (outcome instanceof RuntimeException failure) {
                throw failure;
            }
            return (DeliveryResult) outcome;
        }
    }
}
