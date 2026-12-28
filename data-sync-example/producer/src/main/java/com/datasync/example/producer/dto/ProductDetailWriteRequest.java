package com.datasync.example.producer.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

/**
 * 商品详情新增或修改请求。title 与 example_product_detail.title 列宽一致；
 * content 按 utf8mb4 最坏 4 字节/字符计算不超过 TEXT 65535 字节上限。
 *
 * @author yuan686
 */
public record ProductDetailWriteRequest(
        @NotNull Long id,
        @NotNull Long productId,
        @NotBlank @Size(max = 128) String title,
        @NotBlank @Size(max = 16000) String content
) {
}
