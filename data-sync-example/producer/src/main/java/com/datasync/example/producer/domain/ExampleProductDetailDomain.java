package com.datasync.example.producer.domain;

import com.datasync.example.producer.ExampleProductDetail;
import com.datasync.example.producer.mapper.ProductDetailMapper;
import com.datasync.starter.domain.TenantDataDomain;
import org.springframework.stereotype.Component;

@Component
class ExampleProductDetailDomain extends TenantDataDomain<ExampleProductDetail> {

    ExampleProductDetailDomain(ProductDetailMapper mapper) {
        super(ExampleProductDetail.DETAIL, mapper, ExampleProductDetail::getId);
    }
}
