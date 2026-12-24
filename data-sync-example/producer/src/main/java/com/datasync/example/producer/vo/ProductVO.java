package com.datasync.example.producer.vo;

import com.datasync.example.producer.entity.ProductEntity;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 商品查询结果。
 *
 * @author yuan686
 */
public record ProductVO(
        Long id,
        Long tenantId,
        String name,
        BigDecimal price,
        Integer counter,
        LocalDateTime changedAt,
        Integer isDeleted
) {

    public static ProductVO from(ProductEntity entity) {
        return new ProductVO(entity.getId(), entity.getTenantId(), entity.getName(), entity.getPrice(),
                entity.getCounter(), entity.getChangedAt(), entity.getIsDeleted());
    }
}
