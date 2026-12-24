package com.datasync.example.producer.bus;

import com.datasync.example.producer.mapper.ProductMapper;
import com.datasync.starter.domain.TenantDataDomain;
import org.springframework.stereotype.Component;

/**
 * 商品数据域。Mapper 继承 {@code TenantSnapshotReader} 后，回填与按主键发布都走这四条查询。
 * {@code selectSnapshots} 必须能读到已逻辑删除的行。
 *
 * @author yuan686
 */
@Component
class ExampleProductDomain extends TenantDataDomain<ExampleProduct> {

    ExampleProductDomain(ProductMapper mapper) {
        super(ExampleProduct.PRODUCT, mapper, ExampleProduct::getId);
    }
}
