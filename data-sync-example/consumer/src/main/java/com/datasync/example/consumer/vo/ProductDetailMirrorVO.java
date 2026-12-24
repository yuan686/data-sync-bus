package com.datasync.example.consumer.vo;

import lombok.Data;

import java.time.LocalDateTime;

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
