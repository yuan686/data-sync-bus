package com.datasync.notification.inbox;

import com.datasync.consumer.monitoring.SyncStatus;
import com.datasync.consumer.runtime.ConsumerWorker;

import org.springframework.context.SmartLifecycle;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 可靠通知消费线程的统一启停。每个订阅是独立消费组，不替代镜像同步消费组。
 */
public final class NotificationConsumers implements SmartLifecycle {

    private final Map<String, ConsumerHandle> consumers;
    private volatile boolean running;

    /**
     * @param subscription 稳定通知订阅名
     * @param worker 该订阅的消费线程
     * @param status 该订阅的追平、暂停与失败状态
     */
    public record ConsumerHandle(String subscription, ConsumerWorker worker, SyncStatus status) {

        public ConsumerHandle {
            if (subscription == null || subscription.isBlank() || worker == null || status == null) {
                throw new IllegalArgumentException("通知消费句柄的订阅名、线程与状态均不能为空");
            }
        }
    }

    public NotificationConsumers(List<ConsumerHandle> handles) {
        Map<String, ConsumerHandle> indexed = new LinkedHashMap<>();
        for (ConsumerHandle handle : List.copyOf(handles)) {
            if (indexed.putIfAbsent(handle.subscription(), handle) != null) {
                throw new IllegalArgumentException("通知订阅消费线程重复：" + handle.subscription());
            }
        }
        this.consumers = Collections.unmodifiableMap(indexed);
    }

    @Override
    public void start() {
        consumers.values().forEach(handle -> handle.worker().start());
        running = !consumers.isEmpty();
    }

    @Override
    public void stop() {
        consumers.values().forEach(handle -> handle.worker().stop());
        running = false;
    }

    /**
     * 请求恢复指定通知订阅因重试耗尽而暂停的消费线程。与同步消费者相互独立。
     *
     * @param subscription 稳定通知订阅名
     * @return 是否找到该订阅且消费线程接受了恢复请求
     */
    public boolean resume(String subscription) {
        ConsumerHandle handle = consumers.get(subscription);
        return handle != null && handle.worker().requestResume();
    }

    /**
     * @return 订阅名到消费状态的不可变映射
     */
    public Map<String, SyncStatus> statuses() {
        Map<String, SyncStatus> statuses = new LinkedHashMap<>();
        consumers.forEach((name, handle) -> statuses.put(name, handle.status()));
        return Collections.unmodifiableMap(statuses);
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
