package com.datasync.common.envelope;

import com.datasync.common.support.EnumValues;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

/**
 * 消息来源。两种来源在下游写入逻辑上完全一致，仅用于监控与问题排查。
 *
 * @author yuan686
 */
public enum ChangeSource {

    /** 业务变更。 */
    CHANGE,

    /** 全量重发。 */
    REPUBLISH;

    /** 线协议使用大写枚举名。 */
    @JsonValue
    public String value() {
        return name();
    }

    /**
     * 解析线协议取值。
     *
     * @param value 枚举名，大小写不敏感；空返回 {@code null}
     * @return 消息来源
     * @throws IllegalArgumentException 取值不是已知枚举名
     */
    @JsonCreator
    public static ChangeSource of(String value) {
        return EnumValues.parse(ChangeSource.class, value);
    }
}
