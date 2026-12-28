package com.datasync.example.producer.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;

/**
 * 商品新增或修改请求。字段长度与精度与 example_product 列定义保持一致，
 * 避免超长或超精度数据到数据库才失败。
 *
 * @author yuan686
 */
public record ProductWriteRequest(
        @NotNull Long id,
        @NotBlank @Size(max = 64) String name,
        @NotNull @DecimalMin("0.00") @Digits(integer = 8, fraction = 2) BigDecimal price,
        @Min(0) Integer counter
) {
}
