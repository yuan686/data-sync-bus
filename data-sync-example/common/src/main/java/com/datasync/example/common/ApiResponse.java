package com.datasync.example.common;

import org.slf4j.MDC;

/**
 * 接口统一响应结构。
 *
 * @param success 请求是否成功
 * @param code 业务结果码
 * @param message 失败说明，成功时为 null
 * @param data 响应数据
 * @param traceId 与响应头、日志相同的链路标识
 * @param <T> 响应数据类型
 * @author yuan686
 */
public record ApiResponse<T>(boolean success, String code, String message, T data, String traceId) {

    /**
     * 构造成功响应，取当前链路的 traceId。
     *
     * @param data 响应数据
     * @param <T> 响应数据类型
     * @return 成功响应
     */
    public static <T> ApiResponse<T> ok(T data) {
        return new ApiResponse<>(true, "OK", null, data, MDC.get("traceId"));
    }

    /**
     * 构造失败响应，取当前链路的 traceId。
     *
     * @param code 错误码
     * @param message 失败说明
     * @return 失败响应
     */
    public static ApiResponse<Void> error(ErrorCode code, String message) {
        return new ApiResponse<>(false, code.name(), message, null, MDC.get("traceId"));
    }
}
