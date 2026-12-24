package com.datasync.example.producer.vo;

import com.datasync.example.producer.entity.ProductDetailEntity;

import java.time.LocalDateTime;

/**
 * 商品详情查询结果。
 *
 * @author yuan686
 */
public record ProductDetailVO(
        Long id,
        Long tenantId,
        Long productId,
        String title,
        String content,
        LocalDateTime changedAt,
        Integer isDeleted
) {

    public static ProductDetailVO from(ProductDetailEntity entity) {
        return new ProductDetailVO(entity.getId(), entity.getTenantId(), entity.getProductId(), entity.getTitle(),
                entity.getContent(), entity.getChangedAt(), entity.getIsDeleted());
    }
}
