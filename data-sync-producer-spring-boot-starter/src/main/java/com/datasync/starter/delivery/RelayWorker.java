package com.datasync.starter.delivery;

import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.entity.DeadLetter;
import com.datasync.starter.entity.OutboxEntry;
import com.datasync.starter.outbox.RetryMark;
import com.datasync.starter.outbox.WakeupSignal;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisException;
import org.springframework.context.SmartLifecycle;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;

/**
 * 有界轮询 relay：每个分片一个工作线程，用 Redisson 分片锁竞争归属，
 * 领取按聚合队头与领取优先级排序，条件更新抢占 INFLIGHT，发送结果分类推进状态，毒消息进死信不阻塞队列头。
 * 分片锁靠 Redisson 看门狗；行租约靠 leaseMs + 续租 + renewStaleMs。
 *
 * <p>内部实现，不属于接入方稳定 API。</p>
 *
 * @author yuan686
 */
@Slf4j
public class RelayWorker implements SmartLifecycle {

    private static final long FORCE_STOP_WAIT_SECONDS = 5L;
    /** Redisson 看门狗租期：-1 表示自动续期。 */
    private static final long WATCHDOG_LEASE_TIME = -1L;

    private final String domain;
    private final Set<Integer> shards;
    private final SyncProperties.Publisher config;
    private final RedissonClient redisson;
    private final RelayStateService state;
    private final MessageDispatcher dispatcher;
    private final IdSnapshotHydrator hydrator;
    private final DeliveryMetrics metrics;
    private final WakeupSignal wakeup;
    private final BackoffPolicy backoff;
    private final IntFunction<String> lockKey;

    private volatile boolean running;
    private ExecutorService executor;

    public RelayWorker(String domain, Set<Integer> shards, SyncProperties.Publisher config, RedissonClient redisson,
                       RelayStateService state, MessageDispatcher dispatcher, DeliveryMetrics metrics,
                       WakeupSignal wakeup, BackoffPolicy backoff, IntFunction<String> lockKey) {
        this(domain, shards, config, redisson, state, dispatcher, null, metrics, wakeup, backoff, lockKey);
    }

    public RelayWorker(String domain, Set<Integer> shards, SyncProperties.Publisher config, RedissonClient redisson,
                       RelayStateService state, MessageDispatcher dispatcher, IdSnapshotHydrator hydrator,
                       DeliveryMetrics metrics, WakeupSignal wakeup, BackoffPolicy backoff, IntFunction<String> lockKey) {
        this.domain = domain;
        this.shards = Set.copyOf(shards);
        this.config = config;
        this.redisson = redisson;
        this.state = state;
        this.dispatcher = dispatcher;
        this.hydrator = hydrator;
        this.metrics = metrics;
        this.wakeup = wakeup;
        this.backoff = backoff;
        this.lockKey = lockKey;
    }

    /** 单轮领取+发送+回写；公开供测试直接调用，不依赖锁与线程。 */
    public boolean runOnce(int shard) {
        List<OutboxEntry> rows = state.claim(domain, shard, config.getBatchSize(), config.getLeaseMs());
        if (rows.isEmpty()) {
            return false;
        }
        String token = rows.get(0).getClaimToken();
        List<Long> ids = rows.stream().map(OutboxEntry::getId).toList();
        LeaseHold hold = new LeaseHold(state, ids, token, config.getLeaseMs(), config.getRenewIntervalMs(),
                config.getRenewStaleMs());
        hold.renewIfDue();
        IdSnapshotHydrator.HydrateOutcome hydrated = hydrator == null
                ? new IdSnapshotHydrator.HydrateOutcome(rows, List.of())
                : hydrator.fill(rows);
        MessageDispatcher.SendOutcome outcome = hydrated.ready().isEmpty()
                ? new MessageDispatcher.SendOutcome(List.of(), List.of(), List.of())
                : dispatcher.send(hydrated.ready(), hold::renewIfDue);
        if (!hold.stillHeld()) {
            log.error("总线告警 {} 分片 {} 发送结束时已失去租约，本轮不回写 token={}", domain, shard, token);
            return false;
        }

        if (!outcome.sent().isEmpty()) {
            state.markSent(outcome.sent(), token);
            metrics.sent(outcome.sent().size());
        }

        FailureClassification classified = classifyFailures(outcome, hydrated.retryable());
        List<DeadLetter> dead = classified.dead();
        List<Long> deadIds = classified.deadIds();
        List<RetryMark> retries = classified.retries();
        if (!dead.isEmpty()) {
            state.markDead(dead, deadIds, token, dead.get(0).getFailReason());
            metrics.dead(dead.size());
            log.error("总线告警 {} 分片 {} 事件进入死信 count={} 原因={}", domain, shard, dead.size(),
                    dead.get(0).getFailReason());
        }
        if (!retries.isEmpty()) {
            state.markRetry(retries, token, retries.size() + " 条发送失败，等待下次领取");
            metrics.failed(retries.size());
            log.warn("总线 {} 分片 {} 有 {} 条可重试失败", domain, shard, retries.size());
        }
        // 队头发出后同聚合下一版本才可领；未满批不代表本分片已经排空。
        return true;
    }

    /** 将不可重试与重试超限的事件归入死信，其余按退避策略排队重试。 */
    private FailureClassification classifyFailures(MessageDispatcher.SendOutcome outcome,
                                                   List<MessageDispatcher.Failure> hydratedFailures) {
        List<DeadLetter> dead = new ArrayList<>();
        List<Long> deadIds = new ArrayList<>();
        for (MessageDispatcher.Failure failure : outcome.fatal()) {
            dead.add(deadLetter(failure.row(), failure.reason()));
            deadIds.add(failure.row().getId());
        }
        List<MessageDispatcher.Failure> retryable = new ArrayList<>(hydratedFailures);
        retryable.addAll(outcome.retryable());
        List<RetryMark> retries = new ArrayList<>();
        for (MessageDispatcher.Failure failure : retryable) {
            int attempts = (failure.row().getAttempts() == null ? 0 : failure.row().getAttempts()) + 1;
            if (attempts > config.getMaxAttempts()) {
                dead.add(deadLetter(failure.row(), "重试超限 attempts=" + attempts));
                deadIds.add(failure.row().getId());
            } else {
                retries.add(new RetryMark(failure.row().getId(), backoff.delayMs(attempts)));
            }
        }
        return new FailureClassification(dead, deadIds, retries);
    }

    private record FailureClassification(List<DeadLetter> dead, List<Long> deadIds, List<RetryMark> retries) {
    }

    /** 回收过期 INFLIGHT 租约，防止线程崩溃后永久卡住。由调度器定时调用，不在各分片线程里执行，避免互相死锁。 */
    public void sweepExpired() {
        state.sweepExpiredLeases(domain);
    }

    private static DeadLetter deadLetter(OutboxEntry row, String reason) {
        DeadLetter letter = new DeadLetter();
        letter.setEventId(row.getEventId());
        letter.setDomain(row.getDomain());
        letter.setTenantId(row.getTenantId());
        letter.setAggregateId(row.getAggregateId());
        letter.setAggregateVersion(row.getAggregateVersion());
        letter.setOp(row.getOp());
        letter.setSource(row.getSource());
        letter.setPayloadJson(row.getPayloadJson());
        letter.setSchemaVersion(row.getSchemaVersion());
        letter.setTraceId(row.getTraceId());
        letter.setShard(row.getShard());
        letter.setAttempts(row.getAttempts() == null ? 0 : row.getAttempts());
        letter.setFailReason(reason);
        return letter;
    }

    private void loop(int shard) {
        RLock lock = redisson.getLock(lockKey.apply(shard));
        while (running) {
            try {
                // leaseTime=WATCHDOG_LEASE_TIME 启用 Redisson 看门狗自动续期，与行租约分开
                if (!lock.tryLock(0, WATCHDOG_LEASE_TIME, TimeUnit.MILLISECONDS)) {
                    idleWait();
                    continue;
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RedisException e) {
                // Redis 宕机或网络抖动：本轮拿不到分片锁，线程保持存活，等下个扫描间隔重试。
                // 分片锁只负责多实例归属协调，正确性由 DB 行租约 fencing 兜底，恢复后继续投递。
                log.warn("总线告警 {} 分片 {} 分片锁暂时不可用（Redis 故障），等待下轮重试", domain, shard, e);
                try {
                    idleWait();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
                continue;
            }
            try {
                boolean more;
                do {
                    more = running && runOnce(shard);
                } while (more && running);
            } catch (RuntimeException e) {
                log.error("总线告警 {} 分片 {} relay 异常", domain, shard, e);
            } finally {
                try {
                    if (lock.isHeldByCurrentThread()) {
                        lock.unlock();
                    }
                } catch (RuntimeException e) {
                    log.error("总线告警 {} 分片 {} 释放分片锁失败", domain, shard, e);
                }
            }
            try {
                idleWait();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    private void idleWait() throws InterruptedException {
        wakeup.await(config.getScanIntervalMs());
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        AtomicInteger index = new AtomicInteger();
        executor = Executors.newFixedThreadPool(shards.size(), r -> {
            Thread t = new Thread(r, "bus-relay-" + domain + "-" + index.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
        for (int shard : shards) {
            executor.submit(() -> loop(shard));
        }
    }

    /** 先停领取，等待当前发送与回写，再释放分片锁；超时才中断。 */
    @Override
    public synchronized void stop() {
        running = false;
        wakeup.signal();
        if (executor == null) {
            return;
        }
        executor.shutdown();
        try {
            if (!executor.awaitTermination(config.getStopWaitMs(), TimeUnit.MILLISECONDS)) {
                log.error("总线告警 {} 停机等待超过 {} ms，中断仍在发送的分片线程", domain, config.getStopWaitMs());
                executor.shutdownNow();
                executor.awaitTermination(FORCE_STOP_WAIT_SECONDS, TimeUnit.SECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            executor.shutdownNow();
        }
        executor = null;
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
