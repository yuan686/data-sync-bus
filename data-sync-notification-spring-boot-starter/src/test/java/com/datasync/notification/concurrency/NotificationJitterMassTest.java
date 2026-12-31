package com.datasync.notification.concurrency;

import com.datasync.notification.NotificationTestDatabase;
import com.datasync.notification.config.DataSyncNotificationProperties;
import com.datasync.notification.delivery.DeliveryResult;
import com.datasync.notification.delivery.NotificationIntentDispatcher;
import com.datasync.notification.delivery.NotificationIntentStore;
import com.datasync.notification.delivery.NotificationSender;
import com.datasync.notification.delivery.NotificationTask;
import com.datasync.notification.inbox.NotificationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 网络抖动 + 海量数据的消息安全：2 万条通知意图，渠道前 30% 首发返回“已知未受理”（可安全重试）、
 * 10% 首发抛异常（结果不明，渠道声明幂等可重发）。8 个执行线程反复 dispatchOnce。
 * 验证：全部收敛 SENT、外部动作按 intentId 幂等键恰好执行一次、无重复外发。
 *
 * <p>需要本机 MySQL 测试库。</p>
 *
 * @author yuan686
 */
class NotificationJitterMassTest {

    private static final int TOTAL = 20_000;
    private static final int THREADS = 8;
    private static final long DRAIN_TIMEOUT_MS = 180_000;

    private final DataSource dataSource = NotificationTestDatabase.open();
    private final JdbcTemplate jdbc = new JdbcTemplate(dataSource);
    private final FlakySender sms = new FlakySender("sms");
    private final FlakySender push = new FlakySender("push");

    @BeforeEach
    void reset() {
        jdbc.execute("DROP TABLE IF EXISTS bus_notification_intent");
        NotificationSchema.update(dataSource, false, true);
    }

    @Test
    void jitteredSendsConvergeWithExactlyOneExternalActionPerIntent() throws Exception {
        insertIntents();

        DataSyncNotificationProperties.Dispatch config = new DataSyncNotificationProperties.Dispatch();
        config.setMaxAttempts(5);
        config.setLease(Duration.ofSeconds(30));
        config.setBatchSize(64);
        config.setRetryBaseDelay(Duration.ofMillis(50));
        config.setRetryMaxDelay(Duration.ofMillis(300));
        NotificationIntentDispatcher dispatcher =
                new NotificationIntentDispatcher(config, new NotificationIntentStore(dataSource),
                        List.of(sms, push));

        ExecutorService pool = Executors.newFixedThreadPool(THREADS);
        CountDownLatch done = new CountDownLatch(THREADS);
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        long start = System.currentTimeMillis();

        for (int i = 0; i < THREADS; i++) {
            pool.submit(() -> {
                try {
                    while (System.currentTimeMillis() - start < DRAIN_TIMEOUT_MS) {
                        boolean got = dispatcher.dispatchOnce();
                        if (!got) {
                            int remaining = jdbc.queryForObject(
                                    "SELECT COUNT(*) FROM bus_notification_intent WHERE status <> 'SENT'",
                                    Integer.class);
                            if (remaining == 0) {
                                return;
                            }
                            Thread.sleep(2);
                        }
                    }
                    errors.add(new AssertionError("180 秒内未收敛"));
                } catch (Throwable e) {
                    errors.add(e);
                } finally {
                    done.countDown();
                }
            });
        }
        assertThat(done.await(DRAIN_TIMEOUT_MS + 10_000, TimeUnit.MILLISECONDS))
                .as("全部线程应在时限内结束").isTrue();
        pool.shutdownNow();

        long elapsedMs = System.currentTimeMillis() - start;
        assertThat(errors).as("工作线程不应抛异常").isEmpty();
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_notification_intent WHERE status = 'SENT'", Integer.class))
                .as("全部意图应收敛 SENT").isEqualTo(TOTAL);
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_notification_intent WHERE status <> 'SENT'", Integer.class))
                .as("不应有非终态残留").isZero();
        assertThat(sms.duplicateActions.get() + push.duplicateActions.get())
                .as("外部动作不得按 intentId 重复执行").isZero();
        assertThat(sms.actions.size() + push.actions.size())
                .as("每个意图的外部动作恰好执行一次").isEqualTo(TOTAL);
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_notification_intent WHERE receipt IS NOT NULL", Integer.class))
                .as("全部意图应有受理回执").isEqualTo(TOTAL);
        System.out.printf("通知抖动：8 线程 %d 条意图（30%% 重试失败 + 10%% 结果不明）收敛 %d ms（约 %.0f 条/秒）%n",
                TOTAL, elapsedMs, TOTAL * 1000.0 / Math.max(1, elapsedMs));
    }

    private void insertIntents() {
        List<Object[]> rows = new ArrayList<>(TOTAL);
        for (int i = 0; i < TOTAL; i++) {
            rows.add(new Object[]{
                    UUID.randomUUID().toString(),
                    "event-" + i,
                    "action-" + i,
                    i % 2 == 0 ? "sms" : "push",
                    "{\"text\":\"msg-" + i + "\"}",
            });
        }
        jdbc.batchUpdate("""
                INSERT INTO bus_notification_intent
                    (intent_id, subscriber, domain, event_id, action_key, channel, payload_json, status, attempts)
                VALUES (?, 'jitter-sub', 'jitter-domain', ?, ?, ?, ?, 'PENDING', 0)
                """, rows);
    }

    /**
     * 抖动渠道适配器：外部动作按 intentId 幂等键去重并计数；
     * 首发 30% 返回可重试失败、10% 抛异常（框架按结果不明处理，渠道声明幂等后自动重发）。
     */
    private static final class FlakySender implements NotificationSender {

        private final String channel;
        private final Map<String, Integer> actions = new ConcurrentHashMap<>();
        private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();
        private final AtomicInteger duplicateActions = new AtomicInteger();

        private FlakySender(String channel) {
            this.channel = channel;
        }

        @Override
        public String channel() {
            return channel;
        }

        @Override
        public boolean supportsIdempotentRetry() {
            return true;
        }

        @Override
        public DeliveryResult send(NotificationTask task) {
            int attempt = attempts.computeIfAbsent(task.intentId(), key -> new AtomicInteger()).incrementAndGet();
            if (attempt == 1) {
                int bucket = Math.floorMod(task.intentId().hashCode(), 10);
                if (bucket < 3) {
                    return DeliveryResult.retryable("模拟网关抖动");
                }
                if (bucket == 3) {
                    throw new IllegalStateException("模拟渠道超时，无法确认是否受理");
                }
            }
            if (actions.putIfAbsent(task.intentId(), attempt) != null) {
                duplicateActions.incrementAndGet();
            }
            return DeliveryResult.delivered("receipt-" + channel + "-" + attempt);
        }
    }
}
