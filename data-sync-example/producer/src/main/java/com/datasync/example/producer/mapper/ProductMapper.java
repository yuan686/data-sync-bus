package com.datasync.example.producer.mapper;

import com.datasync.example.producer.bus.ExampleProduct;
import com.datasync.example.producer.entity.ProductEntity;
import com.datasync.starter.domain.TenantSnapshotReader;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.Collection;
import java.util.List;

@Mapper
public interface ProductMapper extends TenantSnapshotReader<ExampleProduct> {

    int insert(@Param("item") ProductEntity item);

    int update(@Param("item") ProductEntity item);

    int logicalDelete(@Param("id") Long id, @Param("tenantId") Long tenantId);

    ProductEntity selectByIdAndTenant(@Param("id") Long id, @Param("tenantId") Long tenantId);

    long countByTenant(@Param("tenantId") Long tenantId);

    List<ProductEntity> pageByTenant(@Param("tenantId") Long tenantId,
                                     @Param("offset") int offset, @Param("limit") int limit);
}
