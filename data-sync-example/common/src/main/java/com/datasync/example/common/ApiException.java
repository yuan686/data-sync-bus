package com.datasync.example.common;

/**
 * 携带业务错误码的接口异常。
 *
 * @author yuan686
 */
public class ApiException extends RuntimeException {

    private final ErrorCode code;

    /**
     * @param code 错误码
     * @param message 失败说明
     */
    public ApiException(ErrorCode code, String message) {
        super(message);
        this.code = code;
    }

    /**
     * 构造参数不合法异常。
     *
     * @param message 失败说明
     * @return 参数不合法异常
     */
    public static ApiException invalid(String message) {
        return new ApiException(ErrorCode.INVALID_ARGUMENT, message);
    }

    /**
     * 构造资源不存在异常。
     *
     * @param message 失败说明
     * @return 资源不存在异常
     */
    public static ApiException notFound(String message) {
        return new ApiException(ErrorCode.NOT_FOUND, message);
    }

    /**
     * 构造数据冲突异常。
     *
     * @param message 失败说明
     * @return 数据冲突异常
     */
    public static ApiException conflict(String message) {
        return new ApiException(ErrorCode.CONFLICT, message);
    }

    /**
     * @return 该异常对应的错误码
     */
    public ErrorCode code() {
        return code;
    }
}
