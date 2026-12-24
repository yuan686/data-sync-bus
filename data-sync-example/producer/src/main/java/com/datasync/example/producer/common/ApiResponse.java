package com.datasync.example.producer.common;

import org.slf4j.MDC;

public record ApiResponse<T>(boolean success, String code, String message, T data, String traceId) {

    public static <T> ApiResponse<T> ok(T data) {
        return new ApiResponse<>(true, "OK", null, data, MDC.get("traceId"));
    }

    public static ApiResponse<Void> error(ErrorCode code, String message) {
        return new ApiResponse<>(false, code.name(), message, null, MDC.get("traceId"));
    }
}
