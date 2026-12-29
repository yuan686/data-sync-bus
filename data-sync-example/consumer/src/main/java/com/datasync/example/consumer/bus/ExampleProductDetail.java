package com.datasync.example.consumer.bus;

import com.datasync.common.domain.DomainKey;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 与生产端约定的商品详情快照，字段名与消息 payload 一致。
 * 生产端 ID 模式会在投递前回查完整行，消费端直接使用消息快照。
 *
 * @author yuan686
 */
@Data
public class ExampleProductDetail {

    /** 商品详情数据域，须与生产端 {@code example-product-detail} 一致。 */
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
