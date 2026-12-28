package com.datasync.notification.handler;

import com.datasync.common.domain.DomainKey;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * 一个通知订阅的稳定标识及其消费的数据域。
 *
 * <p>名称会作为收件箱的订阅方标识，升级、改 topic 或更换实例后必须保持不变；
 * 如果要让同一事件重新进入一套新的业务处理，应使用新名称。</p>
 *
 * @param name 订阅名，最多 96 个字符
 * @param domain 消费的数据域与载荷类型
 * @param <P> 事件携带的快照类型
 */
public record NotificationSubscription<P>(String name, DomainKey<P> domain) {

    private static final int MAX_NAME_LENGTH = 96;
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]{0," + (MAX_NAME_LENGTH - 1) + "}");

    public NotificationSubscription {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(domain, "domain");
        if (!NAME.matcher(name).matches()) {
            throw new IllegalArgumentException(
                    "通知订阅名只能包含字母、数字、点、下划线和连字符，最长 " + MAX_NAME_LENGTH);
        }
    }

    /**
     * @param name 稳定的订阅名
     * @param domain 数据域
     * @param <P> 载荷类型
     * @return 订阅标识
     */
    public static <P> NotificationSubscription<P> of(String name, DomainKey<P> domain) {
        return new NotificationSubscription<>(name, domain);
    }
}
