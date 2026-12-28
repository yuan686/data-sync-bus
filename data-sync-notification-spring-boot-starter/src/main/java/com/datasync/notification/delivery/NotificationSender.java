package com.datasync.notification.delivery;

/**
 * 外部通知渠道适配器。每个渠道注册一个实现，Spring 自动装配；框架不附带任何渠道 SDK。
 */
public interface NotificationSender {

    /**
     * @return 渠道名
     */
    String channel();

    /**
     * 是否保证相同 {@link NotificationTask#intentId()} 的重复请求不会被渠道重复执行。
     * 只有为 {@code true} 时，框架才会在结果不明后自动重发。
     *
     * @return 是否支持幂等重发
     */
    default boolean supportsIdempotentRetry() {
        return false;
    }

    /**
     * 发送一次通知。适配器应把 intentId 映射为渠道幂等键，并在已知未发送时返回可重试失败。
     * 抛出异常、超时或进程崩溃通常无法判断是否已发送，框架不会自动重发。
     *
     * @param task 待发送动作，重试时 intentId 不变
     * @return 明确结果
     */
    DeliveryResult send(NotificationTask task);
}
