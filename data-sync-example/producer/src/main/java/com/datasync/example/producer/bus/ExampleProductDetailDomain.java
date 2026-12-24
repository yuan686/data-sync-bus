package com.datasync.example.producer.bus;

import com.datasync.example.producer.mapper.ProductDetailMapper;
import com.datasync.starter.domain.TenantDataDomain;
import org.springframework.stereotype.Component;

/**
 * 商品详情数据域。本域配置为 ID 模式，事务内只登记主键；
 * {@code selectSnapshots} 仍须提供，供回填分页和提交后的 relay 回查使用。
 *
 * @author yuan686
 */
@Component
class ExampleProductDetailDomain extends TenantDataDomain<ExampleProductDetail> {

    ExampleProductDetailDomain(ProductDetailMapper mapper) {
        super(ExampleProductDetail.DETAIL, mapper, ExampleProductDetail::getId);
    }
}
