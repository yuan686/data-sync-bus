package com.datasync.notification;

import java.util.Objects;

/**
 * 一条待发送通知。框架不解释 payload，也不会补全联系人、模板或渠道参数。
 *
 * @param key 同一事件内的动作标识，用于幂等插入
 * @param channel 渠道名，必须与 {@link NotificationSender#channel()} 一致
 * @param orderingKey 需要按顺序发送时指定；为空表示与其他动作并行
 * @param payload 渠道适配器可序列化的业务内容
 */
public record NotificationAction(String key, String channel, String orderingKey, Object payload) {

    public NotificationAction {
        requireText(key, "key", 128);
        requireText(channel, "channel", 64);
        Objects.requireNonNull(payload, "payload");
        if (orderingKey != null) {
            if (orderingKey.isBlank()) {
                orderingKey = null;
            } else if (orderingKey.length() > 128) {
                throw new IllegalArgumentException("orderingKey 长度不能超过 128");
            }
        }
    }

    /**
     * @param key 同一事件内的动作标识
     * @param channel 渠道名
     * @param payload 通知内容
     * @return 无序通知动作
     */
    public static NotificationAction of(String key, String channel, Object payload) {
        return new NotificationAction(key, channel, null, payload);
    }

    private static void requireText(String value, String field, int maxLength) {
        Objects.requireNonNull(value, field);
        if (value.isBlank() || value.length() > maxLength) {
            throw new IllegalArgumentException(field + " 不能为空且长度不能超过 " + maxLength);
        }
    }
}
