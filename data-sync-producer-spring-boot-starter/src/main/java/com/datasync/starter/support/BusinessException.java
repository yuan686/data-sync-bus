package com.datasync.starter.support;

/**
 * 接入方可捕获的业务校验失败。由本库独立定义，不依赖外部业务工程。
 *
 * <p>典型场景：发布参数为空、PAYLOAD 查不到快照、快照超过大小上限、重发租户为空。
 * starter 不把它映射为 HTTP 状态码，由接入服务自行转换。</p>
 *
 * @author yuan686
 */
public class BusinessException extends RuntimeException {

    /**
     * @param message 面向调用方的失败原因
     */
    public BusinessException(String message) {
        super(message);
    }

    /**
     * @param message 面向调用方的失败原因
     * @param cause   原始异常
     */
    public BusinessException(String message, Throwable cause) {
        super(message, cause);
    }
}
