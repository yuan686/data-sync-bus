package com.datasync.common.envelope;

import com.datasync.common.domain.DomainKey;
import com.datasync.common.support.EnumValues;

/**
 * 按域投递模式。
 *
 * <p>默认 {@link #PAYLOAD}：事务内完整快照进 outbox 与 Kafka。
 * {@link #ID} 为按域可选：事务内只登记主键，提交后由生产端 starter 回查完整快照再投递 Kafka。
 * 两种模式投递到 Kafka 的都是完整快照，消费端保持默认 PAYLOAD 即可。</p>
 *
 * @author yuan686
 */
public enum PayloadMode {

    /** 事务内写入完整快照，outbox 与 Kafka 都携带整行。 */
    PAYLOAD,
    /** 事务内只登记主键，提交后由生产端回查完整快照再投递 Kafka。 */
    ID;

    /**
     * 解析配置值。
     *
     * @param value 配置原文；空视为 {@link #PAYLOAD}
     * @return 投递模式
     * @throws IllegalStateException 取值不是 PAYLOAD 或 ID
     */
    public static PayloadMode parse(String value) {
        if (value == null || value.isBlank()) {
            return PAYLOAD;
        }
        try {
            return EnumValues.parse(PayloadMode.class, value);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("payload-mode 只允许 PAYLOAD 或 ID：" + value);
        }
    }

    /**
     * 写入 outbox 行的 {@code schema_version}。
     * PAYLOAD 为 {@link MessageEnvelope#SCHEMA_VERSION}；
     * ID 为 {@link MessageEnvelope#SCHEMA_VERSION_ID}，只标记待回查，Kafka 信封仍为 2。
     *
     * @return outbox 行使用的模式版本
     */
    public int schemaVersion() {
        return this == ID ? MessageEnvelope.SCHEMA_VERSION_ID : MessageEnvelope.SCHEMA_VERSION;
    }

    /**
     * 该模式的默认 topic。当前两种模式都返回 {@code bus.v1.{domain}}。
     *
     * @param domain 数据域
     * @return 默认 topic
     */
    public String defaultTopic(String domain) {
        return DomainKey.defaultTopic(domain);
    }

    /**
     * 校验信封 {@code schemaVersion} 与当前解析模式一致。
     *
     * @param schemaVersion 信封版本；PAYLOAD 下为空视为兼容旧消息
     * @throws IllegalArgumentException 版本与模式不匹配
     */
    public void requireCompatible(Integer schemaVersion) {
        if (idMode()) {
            if (!Integer.valueOf(MessageEnvelope.SCHEMA_VERSION_ID).equals(schemaVersion)) {
                throw new IllegalArgumentException("ID 模式只接受 schemaVersion="
                        + MessageEnvelope.SCHEMA_VERSION_ID + "，实际=" + schemaVersion);
            }
            return;
        }
        if (schemaVersion != null && schemaVersion >= MessageEnvelope.SCHEMA_VERSION_ID) {
            throw new IllegalArgumentException("PAYLOAD 模式拒绝 schemaVersion=" + schemaVersion);
        }
    }

    /**
     * @return 是否为 ID 模式
     */
    public boolean idMode() {
        return this == ID;
    }
}
