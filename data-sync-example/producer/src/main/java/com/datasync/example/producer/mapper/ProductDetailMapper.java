package com.datasync.example.producer.mapper;

import com.datasync.example.producer.bus.ExampleProductDetail;
import com.datasync.example.producer.entity.ProductDetailEntity;
import com.datasync.starter.domain.TenantSnapshotReader;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

@Mapper
public interface ProductDetailMapper extends TenantSnapshotReader<ExampleProductDetail> {

    int insert(@Param("item") ProductDetailEntity item);

    int update(@Param("item") ProductDetailEntity item);

    int logicalDelete(@Param("id") Long id, @Param("tenantId") Long tenantId);

    ProductDetailEntity selectByIdAndTenant(@Param("id") Long id, @Param("tenantId") Long tenantId);

    long countByTenant(@Param("tenantId") Long tenantId);

    List<ProductDetailEntity> pageByTenant(@Param("tenantId") Long tenantId,
                                           @Param("offset") int offset, @Param("limit") int limit);
}
