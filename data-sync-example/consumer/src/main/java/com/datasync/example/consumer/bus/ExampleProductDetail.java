package com.datasync.example.consumer.bus;

import com.datasync.common.DomainKey;
import lombok.Data;

import java.time.LocalDateTime;

/** 与生产端约定的商品详情快照，字段名与回查结果一致。 */
@Data
public class ExampleProductDetail {

    public static final DomainKey<ExampleProductDetail> DETAIL =
            DomainKey.of("example-product-detail", ExampleProductDetail.class);

    private Long id;
    private Long tenantId;
    private Long productId;
    private String title;
    private String content;
    private LocalDateTime changedAt;
    private Integer isDeleted;
}
