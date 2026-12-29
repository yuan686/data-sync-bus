package com.datasync.example.consumer.bus;

import com.datasync.common.domain.DomainKey;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 与生产端约定的商品快照，字段名与消息 payload 一致。
 *
 * @author yuan686
 */
@Data
public class ExampleProduct {

    /** 商品数据域，须与生产端 {@code example-product} 一致。 */
    public static final DomainKey<ExampleProduct> PRODUCT = DomainKey.of("example-product", ExampleProduct.class);

    private Long id;
    private Long tenantId;
    private String name;
    private BigDecimal price;
    private Integer counter;
    private LocalDateTime changedAt;
    private Integer isDeleted;
}
