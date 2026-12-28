package com.datasync.example.common;

import jakarta.validation.ConstraintViolationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

/**
 * 将示例接口的已知异常统一翻译为 {@link ApiResponse}，并写入同一链路的 traceId。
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
     * 翻译路径、查询参数与模型属性校验异常。
     *
     * @param ex 参数异常
     * @return 统一错误响应
     */
    @ExceptionHandler({ConstraintViolationException.class, MethodArgumentTypeMismatchException.class,
            MissingServletRequestParameterException.class, IllegalArgumentException.class})
    public ResponseEntity<ApiResponse<Void>> handleTypeMismatch(Exception ex) {
        return respond(ErrorCode.INVALID_ARGUMENT, ex.getMessage());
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
        return respond(ErrorCode.CONFLICT, "数据已存在或违反唯一约束");
    }

    /**
     * 兜底处理未预期异常，保留异常堆栈供告警检索。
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
