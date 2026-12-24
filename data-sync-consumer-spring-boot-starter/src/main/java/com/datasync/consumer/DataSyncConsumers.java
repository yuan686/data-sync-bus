package com.datasync.consumer;

import com.datasync.common.DomainKey;
import com.datasync.consumer.internal.ConsumerWorker;
import org.springframework.context.SmartLifecycle;

import java.util.LinkedHashMap;
import java.util.Map;

/** 各数据域消费者的统一启停与状态查询入口。没有开启任何域时也可以注入。 */
public class DataSyncConsumers implements SmartLifecycle {

    public record SyncConsumer(ConsumerWorker worker, SyncStatus status) {
    }

    private final Map<String, SyncConsumer> consumers;
    private volatile boolean running;

    public DataSyncConsumers(Map<String, SyncConsumer> consumers) {
        this.consumers = new LinkedHashMap<>(consumers);
    }

    /** 业务入口按 {@link SyncStatus#isCaughtUp()} 判断镜像表是否已完整；该域未开启时始终为未追平。 */
    public SyncStatus status(DomainKey<?> domain) {
        SyncConsumer consumer = consumers.get(domain.name());
        return consumer == null ? new SyncStatus() : consumer.status();
    }

    /** @return 各已开启域的状态 */
    public Map<String, SyncStatus> statuses() {
        Map<String, SyncStatus> statuses = new LinkedHashMap<>();
        consumers.forEach((domain, consumer) -> statuses.put(domain, consumer.status()));
        return statuses;
    }

    @Override
    public void start() {
        consumers.values().forEach(consumer -> consumer.worker().start());
        running = true;
    }

    /**
     * 启动已开启域的消费线程。未开启返回 false。
     *
     * @return 本次启动成功或已经在运行
     */
    public boolean start(DomainKey<?> domain) {
        SyncConsumer consumer = consumers.get(domain.name());
        if (consumer == null) {
            return false;
        }
        consumer.worker().start();
        running = consumers.values().stream().anyMatch(item -> item.worker().isRunning());
        return true;
    }

    /**
     * 停止该域消费：先 wakeup 再等待离组。未开启返回 false。不影响其他域。
     */
    public boolean stop(DomainKey<?> domain) {
        SyncConsumer consumer = consumers.get(domain.name());
        if (consumer == null) {
            return false;
        }
        consumer.worker().stop();
        running = consumers.values().stream().anyMatch(item -> item.worker().isRunning());
        return true;
    }

    @Override
    public void stop() {
        consumers.values().forEach(consumer -> consumer.worker().stop());
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
