package com.datasync.notification.concurrency;

import com.datasync.notification.NotificationTestDatabase;
import com.datasync.notification.config.DataSyncNotificationProperties;
import com.datasync.notification.delivery.NotificationIntentStore;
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
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 并发 + 海量数据：2 万条通知意图（半数带排序键），8 个执行线程同时
 * {@code claimBatch -> delivered}。验证：每条意图恰好发送一次（幂等抢占）、
 * 同排序键严格按 id 顺序被领取（队头串行在并发下成立）、全部收敛为 SENT。
 *
 * <p>需要本机 MySQL 测试库。</p>
 *
 * @author yuan686
 */
class NotificationIntentStoreConcurrencyTest {

    private static final int TOTAL = 20_000;
    private static final int ORDERED_KEYS = 200;
    private static final int THREADS = 8;
    private static final long DRAIN_TIMEOUT_MS = 180_000;

    private final DataSource dataSource = NotificationTestDatabase.open();
    private final JdbcTemplate jdbc = new JdbcTemplate(dataSource);
    private NotificationIntentStore store;

    /** intent_id -> 领取该意图的线程名；重复领取即失败。 */
    private final Map<String, String> claimedBy = new ConcurrentHashMap<>();
    /** 排序键 -> 领取顺序中的 intent 主键列表。 */
    private final Map<String, List<Long>> orderingSequence = new ConcurrentHashMap<>();
    private final AtomicInteger duplicateClaims = new AtomicInteger();
    private final AtomicLong deliveredCount = new AtomicLong();

    @BeforeEach
    void reset() {
        jdbc.execute("DROP TABLE IF EXISTS bus_notification_intent");
        NotificationSchema.update(dataSource, false, true);
        store = new NotificationIntentStore(dataSource);
    }

    @Test
    void eightThreadsClaimAndDeliverEveryIntentExactlyOnceInOrderingKeyOrder() throws Exception {
        insertIntents();

        DataSyncNotificationProperties.Dispatch config = new DataSyncNotificationProperties.Dispatch();
        config.setRetryBaseDelay(Duration.ofMillis(100));
        config.setRetryMaxDelay(Duration.ofSeconds(1));
        ExecutorService pool = Executors.newFixedThreadPool(THREADS);
        CountDownLatch ready = new CountDownLatch(THREADS);
        CountDownLatch done = new CountDownLatch(THREADS);
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        long start = System.currentTimeMillis();

        for (int i = 0; i < THREADS; i++) {
            int worker = i;
            pool.submit(() -> {
                ready.countDown();
                try {
                    while (deliveredCount.get() < TOTAL
                            && System.currentTimeMillis() - start < DRAIN_TIMEOUT_MS) {
                        List<NotificationIntentStore.Claim> claims =
                                store.claimBatch(config.getMaxAttempts(), config.getLease(), 64);
                        if (claims.isEmpty()) {
                            Thread.sleep(2);
                            continue;
                        }
                        for (NotificationIntentStore.Claim claim : claims) {
                            String previous = claimedBy.putIfAbsent(claim.intentId(), "worker-" + worker);
                            if (previous != null) {
                                duplicateClaims.incrementAndGet();
                            }
                            if (claim.orderingKey() != null) {
                                orderingSequence.computeIfAbsent(claim.orderingKey(), key -> new CopyOnWriteArrayList<>())
                                        .add(claim.id());
                            }
                            if (!store.delivered(claim, "receipt-" + worker)) {
                                errors.add(new AssertionError("delivered 未命中租约：" + claim.intentId()));
                            }
                            deliveredCount.incrementAndGet();
                        }
                    }
                } catch (Throwable e) {
                    errors.add(e);
                } finally {
                    done.countDown();
                }
            });
        }
        assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(done.await(DRAIN_TIMEOUT_MS + 10_000, TimeUnit.MILLISECONDS))
                .as("全部工作线程应在时限内结束").isTrue();
        pool.shutdownNow();

        long elapsedMs = System.currentTimeMillis() - start;
        assertThat(errors).as("工作线程不应抛异常").isEmpty();
        assertThat(duplicateClaims.get()).as("不允许任何意图被重复领取").isZero();
        assertThat(deliveredCount.get()).as("全部意图应恰好交付一次").isEqualTo(TOTAL);
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_notification_intent WHERE status = 'SENT'", Integer.class))
                .isEqualTo(TOTAL);
        assertThat(jdbc.queryForObject(
                "SELECT COUNT(*) FROM bus_notification_intent WHERE status <> 'SENT'", Integer.class))
                .as("不应有非终态残留").isZero();

        // 排序键串行：同键的领取主键序列必须严格递增
        assertThat(orderingSequence).hasSize(ORDERED_KEYS);
        for (Map.Entry<String, List<Long>> entry : orderingSequence.entrySet()) {
            List<Long> ids = entry.getValue();
            assertThat(ids).as("排序键 " + entry.getKey() + " 的领取顺序应严格按主键递增")
                    .isSorted().doesNotHaveDuplicates();
        }
        System.out.printf("通知并发：8 线程 claimBatch+delivered %d 条意图耗时 %d ms（约 %.0f 条/秒）%n",
                TOTAL, elapsedMs, TOTAL * 1000.0 / Math.max(1, elapsedMs));
    }

    /** 批量插入 2 万条意图：半数带排序键（200 键 × 50 条），半数无排序键。 */
    private void insertIntents() {
        List<Object[]> rows = new ArrayList<>(TOTAL);
        for (int i = 0; i < TOTAL; i++) {
            boolean ordered = i % 2 == 0;
            rows.add(new Object[]{
                    UUID.randomUUID().toString(),                      // intent_id
                    "event-" + i,                                      // event_id
                    "action-" + i,                                     // action_key
                    i % 2 == 0 ? "sms" : "push",                       // channel
                    ordered ? "order-key-" + (i / 2 % ORDERED_KEYS) : null, // ordering_key
                    "{\"text\":\"msg-" + i + "\"}",                    // payload_json
            });
        }
        jdbc.batchUpdate("""
                INSERT INTO bus_notification_intent
                    (intent_id, subscriber, domain, event_id, action_key, channel, ordering_key,
                     payload_json, status, attempts)
                VALUES (?, 'stress-sub', 'stress-domain', ?, ?, ?, ?, ?, 'PENDING', 0)
                """, rows);
    }
}
