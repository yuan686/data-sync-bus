package com.datasync.example.producer.bus;

import com.datasync.common.DomainKey;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/** 商品整行快照。不要直接下发 ORM 实体。 */
@Data
public class ExampleProduct {

    public static final DomainKey<ExampleProduct> PRODUCT = DomainKey.of("example-product", ExampleProduct.class);

    private Long id;
    private Long tenantId;
    private String name;
    private BigDecimal price;
    private Integer counter;
    private LocalDateTime changedAt;
    private Integer isDeleted;
}
