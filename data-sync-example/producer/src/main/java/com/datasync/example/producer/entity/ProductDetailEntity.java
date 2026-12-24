package com.datasync.example.producer.entity;

import lombok.Data;

import java.time.LocalDateTime;

/**
 * 与业务表 example_product_detail 对应的持久化模型，与下发快照 {@code ExampleProductDetail} 分离。
 *
 * @author yuan686
 */
@Data
public class ProductDetailEntity {

    private Long id;
    private Long tenantId;
    private Long productId;
    private String title;
    private String content;
    private LocalDateTime changedAt;
    private Integer isDeleted;
}
