package com.datasync.notification.delivery;

/**
 * 渠道适配器返回的明确结果。普通异常会被框架按结果不明处理，避免在可能已提交请求后自动重发。
 */
public sealed interface DeliveryResult permits DeliveryResult.Delivered, DeliveryResult.RetryableFailure,
        DeliveryResult.PermanentFailure, DeliveryResult.Unknown {

    /**
     * @param receipt 渠道受理单号，可为空
     */
    record Delivered(String receipt) implements DeliveryResult {
    }

    /**
     * 已知本次请求没有被受理，可以重试。
     *
     * @param reason 失败摘要
     */
    record RetryableFailure(String reason) implements DeliveryResult {
    }

    /**
     * 参数、权限或业务校验等不可自动恢复的失败。
     *
     * @param reason 失败摘要
     */
    record PermanentFailure(String reason) implements DeliveryResult {
    }

    /**
     * 无法确定渠道是否受理。没有幂等重试能力时框架不会再次发送。
     *
     * @param reason 不确定原因
     */
    record Unknown(String reason) implements DeliveryResult {
    }

    static DeliveryResult delivered(String receipt) {
        return new Delivered(receipt);
    }

    static DeliveryResult retryable(String reason) {
        return new RetryableFailure(reason);
    }

    static DeliveryResult permanent(String reason) {
        return new PermanentFailure(reason);
    }

    static DeliveryResult unknown(String reason) {
        return new Unknown(reason);
    }
}
