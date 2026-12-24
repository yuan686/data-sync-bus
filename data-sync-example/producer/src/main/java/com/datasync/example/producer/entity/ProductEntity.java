package com.datasync.example.producer.entity;

import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 与业务表 example_product 对应的持久化模型，与下发快照 {@code ExampleProduct} 分离。
 *
 * @author yuan686
 */
@Data
public class ProductEntity {

    private Long id;
    private Long tenantId;
    private String name;
    private BigDecimal price;
    private Integer counter;
    private LocalDateTime changedAt;
    private Integer isDeleted;
}
