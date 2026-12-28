package com.datasync.notification.handler;

import com.datasync.common.support.BusConstants;
import com.datasync.common.support.Validations;
import com.datasync.notification.delivery.NotificationSender;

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

    /** 渠道名长度上限，需与 bus_notification_intent.channel 列宽一致。 */
    public static final int MAX_CHANNEL_LENGTH = 64;
    private static final int MAX_KEY_LENGTH = BusConstants.MAX_NAME_LENGTH;
    private static final int MAX_ORDERING_KEY_LENGTH = BusConstants.MAX_NAME_LENGTH;

    public NotificationAction {
        Validations.text(key, "key", MAX_KEY_LENGTH);
        Validations.text(channel, "channel", MAX_CHANNEL_LENGTH);
        Objects.requireNonNull(payload, "payload");
        if (orderingKey != null) {
            if (orderingKey.isBlank()) {
                orderingKey = null;
            } else if (orderingKey.length() > MAX_ORDERING_KEY_LENGTH) {
                throw new IllegalArgumentException("orderingKey 长度不能超过 " + MAX_ORDERING_KEY_LENGTH);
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
}
