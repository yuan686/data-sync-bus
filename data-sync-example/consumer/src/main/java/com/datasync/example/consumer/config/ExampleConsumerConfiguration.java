package com.datasync.example.consumer.config;

import com.datasync.consumer.MirrorDefinition;
import com.datasync.example.consumer.ExampleProduct;
import com.datasync.example.consumer.ExampleProductDetail;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ExampleConsumerConfiguration {

    @Bean
    MirrorDefinition<ExampleProduct> exampleProductMirror() {
        return MirrorDefinition.of(ExampleProduct.PRODUCT)
                .table("mirror_example_product")
                .key("product_id")
                .column("product_name", ExampleProduct::getName)
                .column("price", ExampleProduct::getPrice)
                .column("counter", ExampleProduct::getCounter)
                .column("changed_at", ExampleProduct::getChangedAt)
                .deleted(ExampleProduct::getIsDeleted)
                .ddl("ddl/mirror_example_product.sql")
                .build();
    }

    @Bean
    MirrorDefinition<ExampleProductDetail> exampleProductDetailMirror() {
        return MirrorDefinition.of(ExampleProductDetail.DETAIL)
                .table("mirror_example_product_detail")
                .key("detail_id")
                .column("product_id", ExampleProductDetail::getProductId)
                .column("title", ExampleProductDetail::getTitle)
                .column("content", ExampleProductDetail::getContent)
                .column("changed_at", ExampleProductDetail::getChangedAt)
                .deleted(ExampleProductDetail::getIsDeleted)
                .ddl("ddl/mirror_example_product_detail.sql")
                .build();
    }
}
