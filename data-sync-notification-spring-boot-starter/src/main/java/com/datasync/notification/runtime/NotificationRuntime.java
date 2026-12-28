package com.datasync.notification.runtime;

import com.datasync.consumer.monitoring.SyncStatus;
import com.datasync.notification.delivery.NotificationIntentDispatcher;
import com.datasync.notification.inbox.NotificationConsumers;

import org.springframework.context.SmartLifecycle;

import java.util.Map;

/**
 * 可靠通知模块的统一生命周期。注册了通知处理器才启动消费；只有注册渠道适配器并开启执行器时才启动外发线程。
 */
public final class NotificationRuntime implements SmartLifecycle {

    private final NotificationConsumers consumers;
    private final NotificationIntentDispatcher dispatcher;
    private final NotificationService notifications;
    private volatile boolean running;

    public NotificationRuntime(NotificationConsumers consumers, NotificationIntentDispatcher dispatcher,
                               NotificationService notifications) {
        this.consumers = consumers;
        this.dispatcher = dispatcher;
        this.notifications = notifications;
    }

    @Override
    public void start() {
        consumers.start();
        if (dispatcher != null) {
            dispatcher.start();
        }
        running = true;
    }

    @Override
    public void stop() {
        if (dispatcher != null) {
            dispatcher.stop();
        }
        consumers.stop();
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    /**
     * @return 外部通知已启用时的查询和人工处置入口，否则为空
     */
    public NotificationService notifications() {
        return notifications;
    }

    /**
     * 请求恢复指定通知订阅因入站事务重试耗尽而暂停的消费线程。修复数据库或处理器根因后调用；
     * 没有暂停中的订阅时返回 {@code false}。外部通知发送由意图表独立重试，不占用 Kafka 分区。
     *
     * @param subscription 稳定通知订阅名
     * @return 是否找到该订阅且消费线程接受了恢复请求
     */
    public boolean resumeConsumer(String subscription) {
        return consumers.resume(subscription);
    }

    /**
     * @return 各通知订阅的消费状态，键为稳定订阅名
     */
    public Map<String, SyncStatus> consumerStatuses() {
        return consumers.statuses();
    }
}
