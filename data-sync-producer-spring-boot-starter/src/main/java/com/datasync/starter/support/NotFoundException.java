package com.datasync.starter.support;

/**
 * 资源不存在。由本库独立定义，当前用于重发批次查询不到或不属于当前租户。
 * starter 不把它映射为 HTTP 状态码，由接入服务自行转换。
 *
 * @author yuan686
 */
public class NotFoundException extends RuntimeException {

    /**
     * @param message 面向调用方的失败原因
     */
    public NotFoundException(String message) {
        super(message);
    }

    /**
     * @param message 面向调用方的失败原因
     * @param cause   原始异常
     */
    public NotFoundException(String message, Throwable cause) {
        super(message, cause);
    }
}
