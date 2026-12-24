package com.datasync.example.producer.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

public record ProductDetailQuery(
        @NotNull Long tenantId,
        @Min(1) int pageNo,
        @Min(1) @Max(200) int pageSize
) {

    public ProductDetailQuery {
        if (pageNo == 0) {
            pageNo = 1;
        }
        if (pageSize == 0) {
            pageSize = 20;
        }
    }
}
