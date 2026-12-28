package com.datasync.starter.config;

import org.springframework.context.SmartLifecycle;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.scheduling.support.CronTrigger;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;

/**
 * 定时入口：把「什么时候调度」与「具体做什么」分开，各域任务由调用方扇出。
 * 使用自带调度器，不要求接入方开启 {@code @EnableScheduling}。
 *
 * @author yuan686
 */
public class DomainScheduler implements SmartLifecycle {

    private static final long TICK_INITIAL_DELAY_SECONDS = 10;
    private static final Duration TICK_INTERVAL = Duration.ofSeconds(1);
    private static final long SWEEP_INITIAL_DELAY_SECONDS = 5;
    private static final Duration SWEEP_INTERVAL = Duration.ofSeconds(5);

    private final SyncProperties properties;
    private final ThreadPoolTaskScheduler scheduler;
    private final Runnable createScheduledBatch;
    private final Runnable tick;
    private final Runnable clean;
    private final Runnable sweep;
    private volatile boolean running;

    public DomainScheduler(SyncProperties properties, ThreadPoolTaskScheduler scheduler,
                           Runnable createScheduledBatch, Runnable tick, Runnable clean, Runnable sweep) {
        this.properties = properties;
        this.scheduler = scheduler;
        this.createScheduledBatch = createScheduledBatch;
        this.tick = tick;
        this.clean = clean;
        this.sweep = sweep;
    }

    @Override
    public void start() {
        scheduler.initialize();
        scheduleCron(createScheduledBatch, properties.getRepublish().getCron());
        scheduleCron(clean, properties.getCleanup().getCron());
        scheduler.scheduleWithFixedDelay(tick, Instant.now().plusSeconds(TICK_INITIAL_DELAY_SECONDS), TICK_INTERVAL);
        // 回收过期 INFLIGHT 租约，兜底线程崩溃导致的永久占用。
        scheduler.scheduleWithFixedDelay(sweep, Instant.now().plusSeconds(SWEEP_INITIAL_DELAY_SECONDS),
                SWEEP_INTERVAL);
        running = true;
    }

    @Override
    public void stop() {
        scheduler.shutdown();
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return 0;
    }

    private void scheduleCron(Runnable task, String cron) {
        if (!Scheduled.CRON_DISABLED.equals(cron)) {
            scheduler.schedule(task, new CronTrigger(cron, ZoneId.of(properties.getRepublish().getZone())));
        }
    }
}
