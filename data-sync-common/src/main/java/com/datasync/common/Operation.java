package com.datasync.common;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

import java.util.Locale;

/**
 * 消息操作类型。
 *
 * <p>软删除仍然表示为 {@link #UPDATE}，由整行的删除标记位表达；
 * 只有明确发出删除事件时才用 {@link #DELETE}。</p>
 *
 * <p>{@link #SNAPSHOT} 用于分块增量回填：消费端按整行 UPSERT 处理，
 * 与实时流冲突时实时流覆盖快照（D-06）。</p>
 */
public enum Operation {

    CREATE,
    UPDATE,
    DELETE,
    /** 分块增量回填的快照行（source=REPUBLISH）。 */
    SNAPSHOT;

    /** 线协议使用大写枚举名，与历史消息保持一致。 */
    @JsonValue
    public String value() {
        return name();
    }

    @JsonCreator
    public static Operation of(String value) {
        return value == null ? null : valueOf(value.trim().toUpperCase(Locale.ROOT));
    }
}
