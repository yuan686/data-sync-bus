package com.datasync.consumer;

import com.datasync.common.DomainKey;
import com.datasync.consumer.internal.ConsumerWorker;
import org.springframework.context.SmartLifecycle;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 各数据域消费者的统一启停与状态查询入口。没有开启任何域时也可以注入。
 *
 * <p>实现 {@link SmartLifecycle}，容器启动时自动启动已开启的域。
 * 业务入口按 {@link #status} 返回的 {@link SyncStatus#isCaughtUp()} 判断镜像表是否已完整。</p>
 *
 * @author yuan686
 */
public class DataSyncConsumers implements SmartLifecycle {

    /**
     * 单个数据域的消费线程与状态。由 starter 装配，接入方不要自行构造。
     *
     * @param workers 该域的 Kafka 消费者线程，同组、各自拥有分区
     * @param status 该域同步状态
     */
    public record SyncConsumer(List<ConsumerWorker> workers, SyncStatus status) {

        public SyncConsumer {
            workers = List.copyOf(workers);
        }

        /** 兼容单消费者装配及只关心第一个消费者的调用方。 */
        public SyncConsumer(ConsumerWorker worker, SyncStatus status) {
            this(List.of(worker), status);
        }

        /** 兼容旧调用方；多消费者场景应使用 {@link #workers()}。 */
        public ConsumerWorker worker() {
            return workers.get(0);
        }
    }

    private final Map<String, SyncConsumer> consumers;
    private volatile boolean running;

    /**
     * @param consumers 已开启域到消费者的映射，键为域名
     */
    public DataSyncConsumers(Map<String, SyncConsumer> consumers) {
        this.consumers = new LinkedHashMap<>(consumers);
    }

    /**
     * 查询指定域的同步状态。该域未开启时返回新实例，且始终为未追平。
     *
     * @param domain 数据域
     * @return 同步状态，不会返回 {@code null}
     */
    public SyncStatus status(DomainKey<?> domain) {
        SyncConsumer consumer = consumers.get(domain.name());
        return consumer == null ? new SyncStatus() : consumer.status();
    }

    /**
     * @return 各已开启域的状态，键为域名
     */
    public Map<String, SyncStatus> statuses() {
        Map<String, SyncStatus> statuses = new LinkedHashMap<>();
        consumers.forEach((domain, consumer) -> statuses.put(domain, consumer.status()));
        return statuses;
    }

    /** 启动全部已开启域的消费线程。 */
    @Override
    public void start() {
        consumers.values().forEach(consumer -> consumer.workers().forEach(ConsumerWorker::start));
        running = true;
    }

    /**
     * 启动已开启域的消费线程。该域未开启时返回 {@code false}。
     *
     * @param domain 数据域
     * @return 该域已开启并已启动或原本就在运行
     */
    public boolean start(DomainKey<?> domain) {
        SyncConsumer consumer = consumers.get(domain.name());
        if (consumer == null) {
            return false;
        }
        consumer.workers().forEach(ConsumerWorker::start);
        running = consumers.values().stream().anyMatch(item -> item.workers().stream().anyMatch(ConsumerWorker::isRunning));
        return true;
    }

    /**
     * 停止该域消费：先 wakeup 再等待离组。该域未开启时返回 {@code false}。不影响其他域。
     *
     * @param domain 数据域
     * @return 该域已开启并已发出停止
     */
    public boolean stop(DomainKey<?> domain) {
        SyncConsumer consumer = consumers.get(domain.name());
        if (consumer == null) {
            return false;
        }
        consumer.workers().forEach(ConsumerWorker::stop);
        running = consumers.values().stream().anyMatch(item -> item.workers().stream().anyMatch(ConsumerWorker::isRunning));
        return true;
    }

    /**
     * 请求恢复指定域因重试耗尽而暂停的消费者。排查并修复原因后调用；没有暂停中的消费者时返回
     * {@code false}。恢复后从暂停时保留的位点重新处理，不会跳过失败记录。
     *
     * @param domain 数据域
     * @return 是否至少有一个暂停中的消费者接受了恢复请求
     */
    public boolean resume(DomainKey<?> domain) {
        SyncConsumer consumer = consumers.get(domain.name());
        if (consumer == null) {
            return false;
        }
        boolean accepted = false;
        for (ConsumerWorker worker : consumer.workers()) {
            accepted |= worker.requestResume();
        }
        return accepted;
    }

    /** 停止全部已开启域的消费线程。 */
    @Override
    public void stop() {
        consumers.values().forEach(consumer -> consumer.workers().forEach(ConsumerWorker::stop));
        running = false;
    }

    /** @return 当前是否处于已启动状态 */
    @Override
    public boolean isRunning() {
        return running;
    }
}
