package com.datasync.example.producer.bus;

import com.datasync.common.domain.DomainKey;
import lombok.Data;

import java.math.BigDecimal;
import java.time.LocalDateTime;

/**
 * 商品整行快照，与消费端共用字段名。不要直接下发 ORM 实体。
 * 本域走 PAYLOAD：事务内由 starter 读取完整快照写入 outbox。
 *
 * @author yuan686
 */
@Data
public class ExampleProduct {

    /** 商品数据域，须与 {@code bus.domain} / {@code bus.domains} 及消费端域名一致。 */
    public static final DomainKey<ExampleProduct> PRODUCT = DomainKey.of("example-product", ExampleProduct.class);

    private Long id;
    private Long tenantId;
    private String name;
    private BigDecimal price;
    private Integer counter;
    private LocalDateTime changedAt;
    private Integer isDeleted;
}
