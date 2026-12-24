package com.datasync.example.producer.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

/**
 * 商品详情新增或修改请求。
 *
 * @author yuan686
 */
public record ProductDetailWriteRequest(
        @NotNull Long id,
        @NotNull Long tenantId,
        @NotNull Long productId,
        @NotBlank String title,
        @NotBlank @Size(max = 20000) String content
) {
}
