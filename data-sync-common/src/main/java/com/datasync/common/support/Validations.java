package com.datasync.common.support;

import java.util.Objects;

/**
 * 参数校验共用入口，统一抛出 {@link IllegalArgumentException}。
 *
 * @author yuan686
 */
public final class Validations {

    private Validations() {
    }

    /**
     * 校验参数非空。
     *
     * @param value   待校验值
     * @param message 为空时的异常文案
     * @param <T>     参数类型
     * @return 原值，便于链式使用
     * @throws IllegalArgumentException 参数为空
     */
    public static <T> T notNull(T value, String message) {
        if (value == null) {
            throw new IllegalArgumentException(message);
        }
        return value;
    }

    /**
     * 校验必填文本非空且长度不超过上限。
     *
     * @param value     待校验文本
     * @param field     字段名，用于异常文案
     * @param maxLength 最大长度
     * @return 原值，便于链式使用
     * @throws NullPointerException     文本为空
     * @throws IllegalArgumentException 文本为空白或超过长度上限
     */
    public static String text(String value, String field, int maxLength) {
        Objects.requireNonNull(value, field);
        if (value.isBlank() || value.length() > maxLength) {
            throw new IllegalArgumentException(field + " 不能为空且长度不能超过 " + maxLength);
        }
        return value;
    }
}
