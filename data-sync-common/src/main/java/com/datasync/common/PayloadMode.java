package com.datasync.common;

import java.util.Locale;

/**
 * 按域投递模式。默认 {@link #PAYLOAD}：事务内完整快照进 outbox 与 Kafka。
 * {@link #ID} 为按域可选：事务内只登记主键，提交后由生产端 starter 回查完整快照再投递 Kafka。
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
        return DomainKey.defaultTopic(domain);
    }

    public boolean idMode() {
        return this == ID;
    }
}
