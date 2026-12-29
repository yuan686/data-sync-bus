package com.datasync.notification.delivery;

/**
 * 通知意图落库状态。名称即 {@code bus_notification_intent.status} 的取值。
 */
public enum NotificationIntentStatus {

    /** 已登记，等待领取。 */
    PENDING,
    /** 已领取，正在发送。 */
    SENDING,
    /** 可重试失败，等待下次尝试。 */
    RETRY_WAIT,
    /** 渠道已受理。 */
    SENT,
    /** 不可再自动发送。 */
    FAILED,
    /** 无法确认渠道是否已受理。 */
    UNKNOWN,
    /** 人工取消，未发送。 */
    CANCELLED,
    /** 人工确认失败或不明结果后关闭。 */
    RESOLVED
}
