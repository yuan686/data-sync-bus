package com.datasync.common.support;

import java.nio.charset.StandardCharsets;

/**
 * 文本处理共用入口：UTF-8 字节长度、截断与异常摘要。
 *
 * @author yuan686
 */
public final class Texts {

    private Texts() {
    }

    /**
     * @param value 文本，可为空
     * @return UTF-8 编码后的字节数，空文本为 0
     */
    public static int utf8Length(String value) {
        return value == null ? 0 : value.getBytes(StandardCharsets.UTF_8).length;
    }

    /**
     * 截断文本到指定长度，避免错误摘要超过库表字段容量。
     *
     * @param value     文本，可为空
     * @param maxLength 最大长度
     * @return 截断后的文本；输入为空返回 {@code null}
     */
    public static String truncate(String value, int maxLength) {
        if (value == null || value.length() <= maxLength) {
            return value;
        }
        return value.substring(0, maxLength);
    }

    /**
     * 生成可落库的异常摘要：异常类名加消息，超过字段上限时截断。
     *
     * @param error 异常，非空
     * @return 异常摘要
     */
    public static String errorSummary(Throwable error) {
        String message = error.getMessage();
        String summary = message == null || message.isBlank()
                ? error.getClass().getSimpleName()
                : error.getClass().getSimpleName() + ": " + message;
        return truncate(summary, BusConstants.MAX_ERROR_LENGTH);
    }
}
