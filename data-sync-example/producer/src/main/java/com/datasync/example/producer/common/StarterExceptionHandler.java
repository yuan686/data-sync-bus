package com.datasync.example.producer.common;

import com.datasync.example.common.ApiResponse;
import com.datasync.example.common.ErrorCode;
import com.datasync.starter.support.BusinessException;
import com.datasync.starter.support.NotFoundException;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

/**
 * 将生产端 Starter 抛出的业务与不存在异常翻译为示例统一响应。
 *
 * @author yuan686
 */
@RestControllerAdvice
public class StarterExceptionHandler {

    /**
     * 翻译 Starter 业务异常。
     *
     * @param ex 业务异常
     * @return 统一错误响应
     */
    @ExceptionHandler(BusinessException.class)
    public ResponseEntity<ApiResponse<Void>> handleBusiness(BusinessException ex) {
        return ResponseEntity.status(ErrorCode.BUSINESS_ERROR.status())
                .body(ApiResponse.error(ErrorCode.BUSINESS_ERROR, ex.getMessage()));
    }

    /**
     * 翻译 Starter 资源不存在异常。
     *
     * @param ex 不存在异常
     * @return 统一错误响应
     */
    @ExceptionHandler(NotFoundException.class)
    public ResponseEntity<ApiResponse<Void>> handleNotFound(NotFoundException ex) {
        return ResponseEntity.status(ErrorCode.NOT_FOUND.status())
                .body(ApiResponse.error(ErrorCode.NOT_FOUND, ex.getMessage()));
    }
}
