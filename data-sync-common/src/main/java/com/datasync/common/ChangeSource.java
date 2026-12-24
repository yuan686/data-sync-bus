package com.datasync.common;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

import java.util.Locale;

/**
 * 消息来源。两种来源在下游写入逻辑上完全一致，仅用于监控与问题排查。
 */
public enum ChangeSource {

    /** 业务变更。 */
    CHANGE,

    /** 全量重发。 */
    REPUBLISH;

    @JsonValue
    public String value() {
        return name();
    }

    @JsonCreator
    public static ChangeSource of(String value) {
        return value == null ? null : valueOf(value.trim().toUpperCase(Locale.ROOT));
    }
}
