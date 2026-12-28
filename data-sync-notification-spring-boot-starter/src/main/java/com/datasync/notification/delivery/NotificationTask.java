package com.datasync.notification.delivery;

/**
 * 交给渠道适配器的不可变任务。
 *
 * @param intentId 稳定意图 ID，也是幂等重试标识
 * @param channel 渠道
 * @param orderingKey 顺序键，可为空
 * @param payloadJson JSON 内容
 * @param attempt 本次是第几次尝试
 */
public record NotificationTask(String intentId, String channel, String orderingKey,
                               String payloadJson, int attempt) {
}
