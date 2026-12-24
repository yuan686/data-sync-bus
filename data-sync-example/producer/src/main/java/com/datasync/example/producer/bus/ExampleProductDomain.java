package com.datasync.example.producer.bus;

import com.datasync.example.producer.mapper.ProductMapper;
import com.datasync.starter.domain.TenantDataDomain;
import org.springframework.stereotype.Component;

@Component
class ExampleProductDomain extends TenantDataDomain<ExampleProduct> {

    ExampleProductDomain(ProductMapper mapper) {
        super(ExampleProduct.PRODUCT, mapper, ExampleProduct::getId);
    }
}
