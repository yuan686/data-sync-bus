package com.datasync.starter.config;

import com.datasync.starter.cleanup.OutboxCleaner;
import com.datasync.starter.delivery.RelayWorker;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.monitoring.DeliveryMonitor;
import com.datasync.starter.outbox.ChangeRecorder;
import com.datasync.starter.outbox.OutboxNotification;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.republish.BackfillExecutor;
import com.datasync.starter.republish.RepublishService;

import java.util.List;

/**
 * 一个数据域的全套运行时对象，由 {@link ProducerLifecycle} 统一启停。
 *
 * @author yuan686
 */
public class DomainComponents {

    private final String domain;
    private final DataDomain<?> dataDomain;
    private final OutboxNotification notification;
    private final ChangeRecorder recorder;
    private final RelayWorker worker;
    private final DeliveryMonitor monitor;
    private final BackfillExecutor executor;
    private final OutboxCleaner cleaner;
    private final RepublishService republish;
    private final OutboxStore outboxStore;
    private final int shardCount;
    private volatile boolean running;

    public DomainComponents(String domain, DataDomain<?> dataDomain, OutboxNotification notification, ChangeRecorder recorder,
                            RelayWorker worker, DeliveryMonitor monitor, BackfillExecutor executor,
                            OutboxCleaner cleaner, RepublishService republish) {
        this(domain, dataDomain, notification, recorder, worker, monitor, executor, cleaner, republish, null, 8);
    }

    public DomainComponents(String domain, DataDomain<?> dataDomain, OutboxNotification notification, ChangeRecorder recorder,
                            RelayWorker worker, DeliveryMonitor monitor, BackfillExecutor executor,
                            OutboxCleaner cleaner, RepublishService republish, OutboxStore outboxStore, int shardCount) {
        this.domain = domain;
        this.dataDomain = dataDomain;
        this.notification = notification;
        this.recorder = recorder;
        this.worker = worker;
        this.monitor = monitor;
        this.executor = executor;
        this.cleaner = cleaner;
        this.republish = republish;
        this.outboxStore = outboxStore;
        this.shardCount = shardCount;
    }

    public String domain() {
        return domain;
    }

    /** 只写 outbox 模式下可能为空。 */
    public DataDomain<?> dataDomain() {
        return dataDomain;
    }

    public ChangeRecorder recorder() {
        return recorder;
    }

    public RepublishService republish() {
        return republish;
    }

    public List<RelayWorker> workers() {
        return worker == null || !running ? List.of() : List.of(worker);
    }

    public List<DeliveryMonitor> monitors() {
        return monitor == null || !running ? List.of() : List.of(monitor);
    }

    public List<BackfillExecutor> executors() {
        return executor == null || !running ? List.of() : List.of(executor);
    }

    public List<OutboxCleaner> cleaners() {
        return cleaner == null || !running ? List.of() : List.of(cleaner);
    }

    public boolean running() {
        return running;
    }

    /** @return 是否装配了 relay；只写域没有投递角色 */
    public boolean hasRelay() {
        return worker != null;
    }

    public void start() {
        if (running) {
            return;
        }
        if (worker != null && outboxStore != null
                && outboxStore.countMismatchedShard(domain, shardCount) > 0) {
            throw new IllegalStateException("数据域 " + domain + " 存在与当前 shardCount=" + shardCount
                    + " 不一致的未完成 outbox 行，禁止在飞行中改分片数");
        }
        if (notification != null) {
            notification.start();
        }
        if (worker != null) {
            worker.start();
        }
        running = true;
    }

    public void stop() {
        if (worker != null) {
            worker.stop();
        }
        if (notification != null) {
            notification.stop();
        }
        running = false;
    }
}
