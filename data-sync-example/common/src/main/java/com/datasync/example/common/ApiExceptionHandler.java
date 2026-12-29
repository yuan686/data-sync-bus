package com.datasync.example.common;

import jakarta.validation.ConstraintViolationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

/**
 * 将示例接口的已知异常统一翻译为 {@link ApiResponse}，并写入同一链路的 traceId。
 *
 * <p>框架级异常按对应 4xx 状态返回，避免被兜底处理器误报为 500；参数解析异常不向客户端
 * 回显内部类型与原始异常信息。</p>
 *
 * @author yuan686
 */
@RestControllerAdvice
public class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    /**
     * 翻译业务异常。
     *
     * @param ex 业务异常
     * @return 统一错误响应
     */
    @ExceptionHandler(ApiException.class)
    public ResponseEntity<ApiResponse<Void>> handleApi(ApiException ex) {
        return respond(ex.code(), ex.getMessage());
    }

    /**
     * 翻译请求体参数校验异常。
     *
     * @param ex 参数校验异常
     * @return 统一错误响应
     */
    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiResponse<Void>> handleInvalid(MethodArgumentNotValidException ex) {
        String message = ex.getBindingResult().getFieldErrors().stream()
                .findFirst()
                .map(error -> error.getField() + ": " + error.getDefaultMessage())
                .orElse("请求参数不合法");
        return respond(ErrorCode.INVALID_ARGUMENT, message);
    }

    /**
     * 翻译请求体无法读取（JSON 格式错误、类型不匹配等）。
     *
     * @param ex 请求体解析异常
     * @return 统一错误响应
     */
    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ApiResponse<Void>> handleUnreadable(HttpMessageNotReadableException ex) {
        log.warn("请求体解析失败: {}", ex.getMessage());
        return respond(ErrorCode.INVALID_ARGUMENT, "请求体格式不正确");
    }

    /**
     * 翻译路径、查询参数与模型属性校验异常。不回显原始异常消息，避免泄漏内部类型信息。
     *
     * @param ex 参数异常
     * @return 统一错误响应
     */
    @ExceptionHandler({ConstraintViolationException.class, MethodArgumentTypeMismatchException.class,
            MissingServletRequestParameterException.class, IllegalArgumentException.class})
    public ResponseEntity<ApiResponse<Void>> handleTypeMismatch(Exception ex) {
        if (ex instanceof IllegalArgumentException && !(ex instanceof MethodArgumentTypeMismatchException)) {
            log.warn("请求参数不合法: {}", ex.getMessage());
        }
        return respond(ErrorCode.INVALID_ARGUMENT, "请求参数不合法");
    }

    /**
     * 请求方法不支持。
     *
     * @param ex 方法不支持异常
     * @return 统一错误响应
     */
    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    public ResponseEntity<ApiResponse<Void>> handleMethodNotSupported(HttpRequestMethodNotSupportedException ex) {
        return respond(ErrorCode.METHOD_NOT_ALLOWED, "请求方法不支持");
    }

    /**
     * 请求媒体类型不支持。
     *
     * @param ex 媒体类型异常
     * @return 统一错误响应
     */
    @ExceptionHandler(HttpMediaTypeNotSupportedException.class)
    public ResponseEntity<ApiResponse<Void>> handleMediaType(HttpMediaTypeNotSupportedException ex) {
        return respond(ErrorCode.UNSUPPORTED_MEDIA_TYPE, "不支持的 Content-Type");
    }

    /**
     * 请求路径不存在。
     *
     * @param ex 资源不存在异常
     * @return 统一错误响应
     */
    @ExceptionHandler(NoResourceFoundException.class)
    public ResponseEntity<ApiResponse<Void>> handleNoResource(NoResourceFoundException ex) {
        return respond(ErrorCode.NOT_FOUND, "请求路径不存在");
    }

    /**
     * 唯一约束与外键冲突由全局异常处理器统一翻译。
     *
     * @param ex 数据库约束异常
     * @return 统一错误响应
     */
    @ExceptionHandler({DuplicateKeyException.class, DataIntegrityViolationException.class})
    public ResponseEntity<ApiResponse<Void>> handleConflict(DataIntegrityViolationException ex) {
        log.warn("数据约束冲突", ex);
        return respond(ErrorCode.CONFLICT, "数据已存在或违反约束");
    }

    /**
     * 兜底处理未预期异常，保留异常堆栈供告警检索，不向客户端暴露内部细节。
     *
     * @param ex 未预期异常
     * @return 统一错误响应
     */
    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiResponse<Void>> handleUnexpected(Exception ex) {
        log.error("请求处理失败", ex);
        return respond(ErrorCode.INTERNAL_ERROR, "服务内部错误");
    }

    private ResponseEntity<ApiResponse<Void>> respond(ErrorCode code, String message) {
        return ResponseEntity.status(code.status()).body(ApiResponse.error(code, message));
    }
}
