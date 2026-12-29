package com.datasync.common.support;

import java.util.Locale;

/**
 * 线协议枚举解析共用入口：大小写不敏感，忽略首尾空白。
 *
 * @author yuan686
 */
public final class EnumValues {

    private EnumValues() {
    }

    /**
     * @param type  枚举类型
     * @param value 枚举名，可为空
     * @param <E>   枚举类型
     * @return 对应枚举；输入为空返回 {@code null}
     * @throws IllegalArgumentException 枚举名不存在
     */
    public static <E extends Enum<E>> E parse(Class<E> type, String value) {
        return value == null ? null : Enum.valueOf(type, value.trim().toUpperCase(Locale.ROOT));
    }
}
