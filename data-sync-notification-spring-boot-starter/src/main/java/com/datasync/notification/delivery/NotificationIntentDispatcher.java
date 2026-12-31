package com.datasync.notification.delivery;

import com.datasync.common.support.Backoffs;
import com.datasync.common.support.Texts;
import com.datasync.notification.config.DataSyncNotificationProperties;
import com.datasync.notification.handler.NotificationAction;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 通知意图执行器。与 Kafka 消费线程解耦，渠道慢、失败或进程崩溃都不会阻止消费事件入站。
 */
public final class NotificationIntentDispatcher implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(NotificationIntentDispatcher.class);
    private static final int MIN_IDLE_POLL_MS = 10;
    private static final long STOP_WAIT_MS = 5_000L;
    private static final long FORCE_STOP_WAIT_MS = 1_000L;
    /** 多线程共用本执行器时，租约回收按时间闸门收敛到单线程执行，避免高频并发 UPDATE 互相死锁。 */
    private static final long RECOVER_GATE_MS = 500L;

    private final DataSyncNotificationProperties.Dispatch config;
    private final NotificationIntentStore store;
    private final Map<String, NotificationSender> senders;
    private final Set<String> idempotentChannels;
    private final List<Thread> workers = new ArrayList<>();
    private final AtomicLong generation = new AtomicLong();
    private final AtomicBoolean exhaustedSwept = new AtomicBoolean();
    private final AtomicLong lastRecoverAt = new AtomicLong();
    private volatile boolean running;

    public NotificationIntentDispatcher(DataSyncNotificationProperties.Dispatch config, NotificationIntentStore store,
                                  List<NotificationSender> senders) {
        this.config = config;
        this.store = store;
        Map<String, NotificationSender> indexed = new LinkedHashMap<>();
        Set<String> idempotent = new LinkedHashSet<>();
        for (NotificationSender sender : senders) {
            String channel = sender.channel();
            if (channel == null || channel.isBlank() || channel.length() > NotificationAction.MAX_CHANNEL_LENGTH) {
                throw new IllegalStateException("NotificationSender.channel() 不能为空且长度不能超过 "
                        + NotificationAction.MAX_CHANNEL_LENGTH);
            }
            if (indexed.putIfAbsent(channel, sender) != null) {
                throw new IllegalStateException("通知渠道重复注册：" + channel);
            }
            if (sender.supportsIdempotentRetry()) {
                idempotent.add(channel);
            }
        }
        this.senders = Map.copyOf(indexed);
        this.idempotentChannels = Set.copyOf(idempotent);
    }

    /**
     * 执行一次清理、批量领取和逐条发送。没有到期任务时返回 {@code false}；
     * 主要供测试及受控调度使用。
     *
     * @return 本次是否领取到了通知意图
     */
    public boolean dispatchOnce() {
        if (!exhaustedSwept.get() && exhaustedSwept.compareAndSet(false, true)) {
            try {
                store.expireExhausted(idempotentChannels, config.getMaxAttempts());
            } catch (RuntimeException e) {
                exhaustedSwept.set(false);
                throw e;
            }
        }
        long now = System.currentTimeMillis();
        long last = lastRecoverAt.get();
        // 首次必跑；之后每 500ms 至多一个线程执行租约回收
        if ((last == 0 || now - last >= RECOVER_GATE_MS) && lastRecoverAt.compareAndSet(last, now)) {
            store.recoverExpired(idempotentChannels, config.getMaxAttempts());
        }
        List<NotificationIntentStore.Claim> claims = store.claimBatch(config.getMaxAttempts(),
                config.getLease(), config.getBatchSize());
        for (NotificationIntentStore.Claim claim : claims) {
            dispatch(claim);
        }
        return !claims.isEmpty();
    }

    /** 发送单个已领取的通知意图，按渠道结果分类推进状态；渠道结果不影响其余意图。 */
    private void dispatch(NotificationIntentStore.Claim claim) {
        NotificationSender sender = senders.get(claim.channel());
        if (sender == null) {
            warnIfLost(claim, store.failed(claim, "未注册渠道适配器：" + claim.channel()));
            return;
        }
        NotificationTask task = new NotificationTask(claim.intentId(), claim.channel(), claim.orderingKey(),
                claim.payloadJson(), claim.attempts());
        DeliveryResult result;
        try {
            result = sender.send(task);
        } catch (RuntimeException e) {
            result = DeliveryResult.unknown("渠道调用异常，无法判断是否已受理：" + Texts.errorSummary(e));
        }
        if (result == null) {
            result = DeliveryResult.unknown("渠道适配器返回空结果");
        }
        switch (result) {
            case DeliveryResult.Delivered delivered ->
                    warnIfLost(claim, store.delivered(claim, delivered.receipt()));
            case DeliveryResult.RetryableFailure failed -> retryOrFail(claim, failed.reason());
            case DeliveryResult.PermanentFailure failed ->
                    warnIfLost(claim, store.failed(claim, failed.reason()));
            case DeliveryResult.Unknown unknown -> {
                if (sender.supportsIdempotentRetry()) {
                    retryOrUnknown(claim, "结果不明，渠道支持幂等重发：" + unknown.reason());
                } else {
                    warnIfLost(claim, store.unknown(claim, unknown.reason()));
                }
            }
        }
    }

    private void retryOrFail(NotificationIntentStore.Claim claim, String reason) {
        if (claim.attempts() >= config.getMaxAttempts()) {
            warnIfLost(claim, store.failed(claim, "重试耗尽：" + reason));
            return;
        }
        warnIfLost(claim, store.retryLater(claim, backoffMs(claim.attempts()), reason));
    }

    /** 渠道结果不明时，耗尽预算后仍必须保持 UNKNOWN，不能用 FAILED 暗示尚未发送。 */
    private void retryOrUnknown(NotificationIntentStore.Claim claim, String reason) {
        if (claim.attempts() >= config.getMaxAttempts()) {
            warnIfLost(claim, store.unknown(claim, "重试耗尽，最后结果仍不明：" + reason));
            return;
        }
        warnIfLost(claim, store.retryLater(claim, backoffMs(claim.attempts()), reason));
    }

    private void warnIfLost(NotificationIntentStore.Claim claim, boolean updated) {
        if (!updated) {
            log.warn("通知意图 {} 更新时已失去租约或状态已变化，本次结果不覆盖数据库", claim.intentId());
        }
    }

    long backoffMs(int attempts) {
        long base = Math.max(0, config.getRetryBaseDelay().toMillis());
        long max = Math.max(base, config.getRetryMaxDelay().toMillis());
        return Backoffs.exponentialMs(base, max, attempts);
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        long runId = generation.incrementAndGet();
        running = true;
        for (int i = 0; i < config.getThreads(); i++) {
            int index = i + 1;
            Thread thread = new Thread(() -> loop(index, runId), "bus-notification-" + index);
            thread.setDaemon(true);
            workers.add(thread);
            thread.start();
        }
    }

    private void loop(int index, long runId) {
        long idleWaitMs = Math.max(MIN_IDLE_POLL_MS, config.getPollInterval().toMillis());
        while (active(runId)) {
            try {
                if (!dispatchOnce()) {
                    Thread.sleep(idleWaitMs);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                if (!active(runId)) {
                    return;
                }
                log.error("通知执行器线程 {} 异常，稍后重试", index, e);
                try {
                    Thread.sleep(idleWaitMs);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    @Override
    public synchronized void stop() {
        generation.incrementAndGet();
        running = false;
        boolean interrupted = false;
        for (Thread worker : workers) {
            try {
                worker.join(STOP_WAIT_MS);
            } catch (InterruptedException e) {
                interrupted = true;
                break;
            }
        }
        for (Thread worker : workers) {
            if (worker.isAlive()) {
                worker.interrupt();
            }
        }
        for (Thread worker : workers) {
            if (worker.isAlive()) {
                try {
                    worker.join(FORCE_STOP_WAIT_MS);
                } catch (InterruptedException e) {
                    interrupted = true;
                    break;
                }
            }
        }
        workers.clear();
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private boolean active(long runId) {
        return running && generation.get() == runId;
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
