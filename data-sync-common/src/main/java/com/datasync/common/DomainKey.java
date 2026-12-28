package com.datasync.common;

import java.util.Objects;
import java.util.regex.Pattern;

/**
 * 数据域标识：域名与整行内容类型只定义一次，放在业务的共享模块，生产端与消费端共用。
 *
 * <p>域名只允许字母、数字、下划线、中划线，最长 32 位，须与 {@code bus.domain} /
 * {@code bus.domains} 以及消费端 {@code data-sync.consumer.domains.{domain}} 一致。</p>
 *
 * @param name        数据域，与 {@code bus.domain} 一致，也用于推导 topic
 * @param payloadType 整行内容类型
 * @param <P>         整行内容
 *
 * @author yuan686
 */
public record DomainKey<P>(String name, Class<P> payloadType) {

    /** 长度上限与 bus_outbox.domain 列一致。 */
    private static final int MAX_NAME_LENGTH = 32;
    private static final Pattern NAME = Pattern.compile("[A-Za-z0-9_-]{1," + MAX_NAME_LENGTH + "}");
    /** PAYLOAD 与当前 Kafka 投递共用的 topic 前缀。 */
    private static final String PAYLOAD_TOPIC_PREFIX = "bus.v1.";
    /** 历史预留的 ID 模式 topic 前缀。 */
    private static final String ID_TOPIC_PREFIX = "bus.v3.";

    /**
     * 校验域名与内容类型。
     *
     * @throws IllegalArgumentException 域名不合法或 {@code payloadType} 为空
     */
    public DomainKey {
        if (name == null || !NAME.matcher(name).matches()) {
            throw new IllegalArgumentException("数据域只允许字母、数字、下划线、中划线，最长 32 位：" + name);
        }
        Objects.requireNonNull(payloadType, "payloadType 必填");
    }

    /**
     * 默认 topic。PAYLOAD 与 ID 模式当前都使用该名称。
     *
     * @param domain 数据域
     * @return {@code bus.v1.{domain}}
     */
    public static String defaultTopic(String domain) {
        return PAYLOAD_TOPIC_PREFIX + domain;
    }

    /**
     * 历史预留的 ID 模式 topic 名。当前生产端与消费端都使用 {@link #defaultTopic(String)}，
     * 接入方不要按本方法推导订阅主题。
     *
     * @param domain 数据域
     * @return {@code bus.v3.{domain}}
     */
    public static String defaultIdTopic(String domain) {
        return ID_TOPIC_PREFIX + domain;
    }

    /**
     * 构造并校验数据域标识。
     *
     * @param name        数据域
     * @param payloadType 整行内容类型
     * @param <P>         整行内容
     * @return 数据域标识
     * @throws IllegalArgumentException 域名不合法或 {@code payloadType} 为空
     */
    public static <P> DomainKey<P> of(String name, Class<P> payloadType) {
        return new DomainKey<>(name, payloadType);
    }
}
