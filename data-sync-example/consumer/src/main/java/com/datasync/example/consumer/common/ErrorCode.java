package com.datasync.example.consumer.common;

import org.springframework.http.HttpStatus;

public enum ErrorCode {

    INVALID_ARGUMENT(HttpStatus.BAD_REQUEST),
    INTERNAL_ERROR(HttpStatus.INTERNAL_SERVER_ERROR);

    private final HttpStatus status;

    ErrorCode(HttpStatus status) {
        this.status = status;
    }

    public HttpStatus status() {
        return status;
    }
}
