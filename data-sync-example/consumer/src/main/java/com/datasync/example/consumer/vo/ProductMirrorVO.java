package com.datasync.example.consumer.vo;

import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 商品镜像查询结果。
 *
 * @author yuan686
 */
@Data
public class ProductMirrorVO {

    private Long productId;
    private Long tenantId;
    private String productName;
    private BigDecimal price;
    private Integer counter;
    private LocalDateTime changedAt;
    private Integer isDeleted;
    private Long aggregateVersion;
    private LocalDateTime syncedTime;
}
