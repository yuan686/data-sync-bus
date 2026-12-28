package com.datasync.notification.inbox;

import com.datasync.common.domain.DomainKey;
import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.envelope.Operation;
import com.datasync.consumer.change.Change;
import com.datasync.notification.NotificationTestDatabase;
import com.datasync.notification.handler.NotificationAction;
import com.datasync.notification.handler.NotificationHandler;
import com.datasync.notification.handler.NotificationSubscription;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 验证收件箱、业务写入和通知意图的原子性及回填过滤。
 */
@SuppressWarnings({"rawtypes", "unchecked"})
class NotificationEventProcessorTest {

    private static final DomainKey<Map> DOMAIN = DomainKey.of("order-paid", Map.class);
    private static final String SUBSCRIBER = "order-notify";

    private final DataSource dataSource = NotificationTestDatabase.open();
    private final JdbcTemplate jdbc = new JdbcTemplate(dataSource);
    private final NotificationInboxStore store = new NotificationInboxStore(dataSource);
    private final AtomicInteger invocations = new AtomicInteger();
    private final AtomicBoolean failing = new AtomicBoolean();

    @BeforeEach
    void reset() {
        jdbc.execute("DROP TABLE IF EXISTS bus_notification_intent, bus_notification_inbox, notification_test_notice");
        jdbc.execute("CREATE TABLE notification_test_notice (event_id VARCHAR(128) PRIMARY KEY, note VARCHAR(255))");
        NotificationSchema.update(dataSource, true, true);
        invocations.set(0);
        failing.set(false);
    }

    @Test
    void businessWriteInboxAndIntentCommitTogetherAndDuplicateEventIsIgnored() {
        NotificationEventProcessor<Map> processor = processor(handler(true), false);
        Change<Map> event = event("e-1", Operation.UPDATE, ChangeSource.CHANGE);

        processor.upsertBatch(java.util.List.of(event));
        processor.upsertBatch(java.util.List.of(event));

        assertThat(invocations).hasValue(1);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM notification_test_notice", Integer.class)).isEqualTo(1);
        assertThat(count("bus_notification_inbox")).isEqualTo(1);
        assertThat(count("bus_notification_intent")).isEqualTo(2);
        assertThat(jdbc.queryForObject("SELECT payload_json FROM bus_notification_intent ORDER BY id LIMIT 1",
                String.class)).contains("\"amount\"").contains("10");
    }

    @Test
    void failureRollsBackLocalWriteInboxAndIntentsSoWholeEventCanRetry() {
        failing.set(true);
        NotificationEventProcessor<Map> failingProcessor = processor(handler(true), false);

        assertThatThrownBy(() -> failingProcessor.upsertBatch(
                java.util.List.of(event("e-2", Operation.UPDATE, ChangeSource.CHANGE))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("下游暂时失败");

        assertThat(count("notification_test_notice")).isZero();
        assertThat(count("bus_notification_inbox")).isZero();
        assertThat(count("bus_notification_intent")).isZero();

        failing.set(false);
        failingProcessor.upsertBatch(java.util.List.of(event("e-2", Operation.UPDATE, ChangeSource.CHANGE)));
        assertThat(count("notification_test_notice")).isEqualTo(1);
        assertThat(count("bus_notification_inbox")).isEqualTo(1);
        assertThat(count("bus_notification_intent")).isEqualTo(2);
    }

    @Test
    void backfillIsRecordedAsHandledByDefaultWithoutInvokingBusinessCode() {
        NotificationEventProcessor<Map> processor = processor(handler(true), false);

        processor.upsertBatch(java.util.List.of(event("e-3", Operation.SNAPSHOT, ChangeSource.REPUBLISH)));

        assertThat(invocations).hasValue(0);
        assertThat(count("notification_test_notice")).isZero();
        assertThat(count("bus_notification_intent")).isZero();
        assertThat(count("bus_notification_inbox")).isEqualTo(1);
    }

    @Test
    void caseSensitiveActionKeysAndUnicodeChannelsRoundTripThroughMysql() {
        store.enqueue(SUBSCRIBER, DOMAIN.name(), "Case-Event",
                java.util.List.of(
                        new NotificationInboxStore.PendingAction("intent-upper",
                                NotificationAction.of("Owner", "站内信", Map.of("amount", 10))),
                        new NotificationInboxStore.PendingAction("intent-lower",
                                NotificationAction.of("owner", "站内信", Map.of("amount", 20)))));

        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM bus_notification_intent", Integer.class)).isEqualTo(2);
        assertThat(jdbc.queryForList("SELECT channel FROM bus_notification_intent ORDER BY intent_id", String.class))
                .containsOnly("站内信");
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM bus_notification_intent "
                + "WHERE action_key = 'Owner' AND ordering_key IS NULL", Integer.class)).isEqualTo(1);
        assertThat(store.claim(SUBSCRIBER, DOMAIN.name(), "Case-Event")).isTrue();
        assertThat(store.claim(SUBSCRIBER, DOMAIN.name(), "case-event")).isTrue();
    }

    private NotificationEventProcessor<Map> processor(NotificationHandler<Map> handler, boolean includeBackfill) {
        return new NotificationEventProcessor<>(store, handler, includeBackfill, true);
    }

    private NotificationHandler<Map> handler(boolean enqueue) {
        NotificationSubscription<Map> subscription = NotificationSubscription.of(SUBSCRIBER, DOMAIN);
        return new NotificationHandler<>() {
            @Override
            public NotificationSubscription<Map> subscription() {
                return subscription;
            }

            @Override
            public void handle(Change<Map> event, com.datasync.notification.handler.NotificationActions actions) {
                invocations.incrementAndGet();
                jdbc.update("INSERT INTO notification_test_notice (event_id, note) VALUES (?, ?)",
                        event.getEventId(), "created");
                if (enqueue) {
                    actions.enqueue(new NotificationAction("sms", "sms", "user-1", Map.of("amount", 10)));
                    actions.enqueue(NotificationAction.of("push", "push", Map.of("amount", 10)));
                }
                if (failing.get()) {
                    throw new IllegalStateException("下游暂时失败");
                }
            }
        };
    }

    private Change<Map> event(String eventId, Operation op, ChangeSource source) {
        MessageEnvelope<Map> envelope = MessageEnvelope.<Map>builder()
                .eventId(eventId).domain(DOMAIN.name()).schemaVersion(2).tenantId(1L)
                .aggregateId("100").aggregateVersion(1).op(op).source(source)
                .payload(Map.of("amount", 10)).build();
        return Change.of(envelope, Map::of, payload -> 0);
    }

    private int count(String table) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM " + table, Integer.class);
    }
}
