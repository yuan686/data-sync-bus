package com.datasync.starter.support;

/**
 * 业务校验失败异常，由本库独立定义。
 *
 * <p>独立定义而不是依赖业务 common 包，使本库可以脱离原工程单独发布与构建。</p>
 */
public class BusinessException extends RuntimeException {

    public BusinessException(String message) {
        super(message);
    }

    public BusinessException(String message, Throwable cause) {
        super(message, cause);
    }
}
