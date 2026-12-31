package com.datasync.notification.delivery;

import io.micrometer.core.instrument.MeterRegistry;

import java.util.concurrent.TimeUnit;

/**
 * {@link NotificationSender} 装饰器：在原适配器外层补充 Micrometer 指标，
 * 不改变渠道语义、幂等承诺与返回结果。计数按渠道与结果分类，耗时按渠道记录。
 *
 * <p>渠道名与结果标签是低基数维度，适合按渠道监控发送量、成功率与延迟。</p>
 *
 * @author yuan686
 */
public final class MonitoringNotificationSender implements NotificationSender {

    private static final String METRIC_SEND = "data-sync.notification.send";
    private static final String METRIC_SEND_TIME = "data-sync.notification.send.time";
    private static final String TAG_CHANNEL = "channel";
    private static final String TAG_RESULT = "result";

    private final NotificationSender delegate;
    private final MeterRegistry registry;

    public MonitoringNotificationSender(NotificationSender delegate, MeterRegistry registry) {
        this.delegate = delegate;
        this.registry = registry;
    }

    @Override
    public String channel() {
        return delegate.channel();
    }

    @Override
    public boolean supportsIdempotentRetry() {
        return delegate.supportsIdempotentRetry();
    }

    @Override
    public DeliveryResult send(NotificationTask task) {
        long start = System.nanoTime();
        String outcome = "error";
        try {
            DeliveryResult result = delegate.send(task);
            outcome = tagOf(result);
            return result;
        } finally {
            registry.counter(METRIC_SEND, TAG_CHANNEL, delegate.channel(), TAG_RESULT, outcome).increment();
            registry.timer(METRIC_SEND_TIME, TAG_CHANNEL, delegate.channel())
                    .record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
        }
    }

    private static String tagOf(DeliveryResult result) {
        if (result instanceof DeliveryResult.Delivered) {
            return "delivered";
        }
        if (result instanceof DeliveryResult.RetryableFailure) {
            return "retryable";
        }
        if (result instanceof DeliveryResult.PermanentFailure) {
            return "permanent";
        }
        return "unknown";
    }
}
