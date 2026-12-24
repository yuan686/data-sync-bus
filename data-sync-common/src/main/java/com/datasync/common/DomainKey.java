package com.datasync.common;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * 数据域标识：域名与整行内容类型只定义一次，放在业务的 api 模块，生产端与消费端共用。
 *
 * @param name        数据域，与 {@code bus.domain} 一致，也用于推导 topic
 * @param payloadType 整行内容类型
 * @param <P>         整行内容
 */
public record DomainKey<P>(String name, Class<P> payloadType) {

    /** 长度上限与 bus_outbox.domain 列一致。 */
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9_-]{1,32}");

    public DomainKey {
        if (name == null || !NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("数据域只允许字母、数字、下划线、中划线，最长 32 位：" + name);
        }
        Objects.requireNonNull(payloadType, "payloadType 必填");
    }

    /**
     * @return PAYLOAD 模式默认 topic {@code bus.v1.{domain}}。
     */
    public static String defaultTopic(String domain) {
        return "bus.v1." + domain;
    }

    /** @return ID 模式默认 topic {@code bus.v3.{domain}} */
    public static String defaultIdTopic(String domain) {
        return "bus.v3." + domain;
    }

    public static <P> DomainKey<P> of(String name, Class<P> payloadType) {
        return new DomainKey<>(name, payloadType);
    }
}
