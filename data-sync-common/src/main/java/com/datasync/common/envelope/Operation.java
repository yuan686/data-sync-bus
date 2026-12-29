package com.datasync.common.envelope;

import com.datasync.common.support.EnumValues;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

/**
 * 消息操作类型。
 *
 * <p>软删除仍然表示为 {@link #UPDATE}，由整行的删除标记位表达；
 * 只有明确发出删除事件时才用 {@link #DELETE}。</p>
 *
 * <p>{@link #SNAPSHOT} 用于分块增量回填：消费端按整行 UPSERT 处理。
 * 同一聚合若在回填窗口内又出现实时变更，消费端按 {@code aggregate_version} 保留更新的版本。</p>
 *
 * @author yuan686
 */
public enum Operation {

    /** 新增。 */
    CREATE,
    /** 修改。业务逻辑删除也用本类型，由快照删除标记表达。 */
    UPDATE,
    /** 明确删除事件；消息 payload 为空对象。 */
    DELETE,
    /** 分块增量回填的快照行（source=REPUBLISH）。 */
    SNAPSHOT;

    /** 线协议使用大写枚举名，与历史消息保持一致。 */
    @JsonValue
    public String value() {
        return name();
    }

    /**
     * 解析线协议取值。
     *
     * @param value 枚举名，大小写不敏感；空返回 {@code null}
     * @return 操作类型
     * @throws IllegalArgumentException 取值不是已知枚举名
     */
    @JsonCreator
    public static Operation of(String value) {
        return EnumValues.parse(Operation.class, value);
    }
}
