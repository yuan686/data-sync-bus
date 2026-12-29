package com.datasync.example.producer.bus;

import com.datasync.common.domain.DomainKey;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * 商品详情整行快照。内容字段较大，本域走 ID 投递：事务内只登记主键，提交后由 starter 回查完整行再发 Kafka。
 *
 * @author yuan686
 */
@Data
public class ExampleProductDetail {

    /** 商品详情数据域。本域配置为 ID 模式，消费端仍使用默认 PAYLOAD。 */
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
