package com.datasync.common;

import java.util.Locale;

/**
 * 按域投递模式。默认 {@link #PAYLOAD}：事务内完整快照进 outbox 与 Kafka。
 * {@link #ID} 为按域可选：Kafka 以身份字段为主，消费端回查整行。
 */
public enum PayloadMode {

    PAYLOAD,
    ID;

    /** 解析配置值；空视为 PAYLOAD。非法取值抛错，由启动路径调用。 */
    public static PayloadMode parse(String value) {
        if (value == null || value.isBlank()) {
            return PAYLOAD;
        }
        try {
            return PayloadMode.valueOf(value.trim().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("payload-mode 只允许 PAYLOAD 或 ID：" + value);
        }
    }

    public int schemaVersion() {
        return this == ID ? MessageEnvelope.SCHEMA_VERSION_ID : MessageEnvelope.SCHEMA_VERSION;
    }

    public String defaultTopic(String domain) {
        return this == ID ? DomainKey.defaultIdTopic(domain) : DomainKey.defaultTopic(domain);
    }

    public boolean idMode() {
        return this == ID;
    }
}
