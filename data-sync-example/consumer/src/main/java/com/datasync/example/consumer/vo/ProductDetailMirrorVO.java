package com.datasync.example.consumer.vo;

import lombok.Data;

import java.time.LocalDateTime;

/**
 * 商品详情镜像查询结果。
 *
 * @author yuan686
 */
@Data
public class ProductDetailMirrorVO {

    private Long detailId;
    private Long tenantId;
    private Long productId;
    private String title;
    private String content;
    private LocalDateTime changedAt;
    private Integer isDeleted;
    private Long aggregateVersion;
    private LocalDateTime syncedTime;
}
