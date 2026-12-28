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
        this(domain, dataDomain, notification, recorder, worker, monitor, executor, cleaner, republish, null,
                SyncProperties.Publisher.DEFAULT_SHARD_COUNT);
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

    /**
     * 返回该组组件对应的数据域名称
     */
    public String domain() {
        return domain;
    }

    /** 只写 outbox 模式下可能为空。 */
    public DataDomain<?> dataDomain() {
        return dataDomain;
    }

    /**
     * 返回该域的变更记录器
     */
    public ChangeRecorder recorder() {
        return recorder;
    }

    /**
     * 返回该域的重发服务
     * @return 该域的重发服务
     */
    public RepublishService republish() {
        return republish;
    }

    /**
     * 返回该域的分片 relay 工作线程列表
     * @return 分片 relay 工作线程列表
     */
    public List<RelayWorker> workers() {
        return worker == null || !running ? List.of() : List.of(worker);
    }

    /**
     * 返回该域的投递监控列表
     * @return 投递监控列表
     */
    public List<DeliveryMonitor> monitors() {
        return monitor == null || !running ? List.of() : List.of(monitor);
    }

    /**
     * 返回该域的回填执行器列表
     * @return 回填执行器列表
     */
    public List<BackfillExecutor> executors() {
        return executor == null || !running ? List.of() : List.of(executor);
    }

    /**
     * 返回该域的 outbox 清理器列表
     * @return outbox 清理器列表
     */
    public List<OutboxCleaner> cleaners() {
        return cleaner == null || !running ? List.of() : List.of(cleaner);
    }

    /**
     * 返回该域的投递组件是否处于运行状态
     * @return 组件是否处于运行状态
     */
    public boolean running() {
        return running;
    }

    /** @return 是否装配了 relay；只写域没有投递角色 */
    public boolean hasRelay() {
        return worker != null;
    }

    /**
     * 启动该域的全部 relay、监控与回填组件
     */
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

    /**
     * 停止该域的全部投递组件并释放锁资源
     */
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
