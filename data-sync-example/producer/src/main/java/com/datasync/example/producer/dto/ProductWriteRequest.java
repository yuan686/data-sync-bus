package com.datasync.example.producer.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.math.BigDecimal;

/**
 * 商品新增或修改请求。
 *
 * @author yuan686
 */
public record ProductWriteRequest(
        @NotNull Long id,
        @NotNull Long tenantId,
        @NotBlank String name,
        @NotNull @DecimalMin("0.00") BigDecimal price,
        @Min(0) Integer counter
) {
}
