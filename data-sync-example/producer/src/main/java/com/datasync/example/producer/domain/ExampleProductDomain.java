package com.datasync.example.producer.domain;

import com.datasync.example.producer.ExampleProduct;
import com.datasync.example.producer.mapper.ProductMapper;
import com.datasync.starter.domain.TenantDataDomain;
import org.springframework.stereotype.Component;

@Component
class ExampleProductDomain extends TenantDataDomain<ExampleProduct> {

    ExampleProductDomain(ProductMapper mapper) {
        super(ExampleProduct.PRODUCT, mapper, ExampleProduct::getId);
    }
}
