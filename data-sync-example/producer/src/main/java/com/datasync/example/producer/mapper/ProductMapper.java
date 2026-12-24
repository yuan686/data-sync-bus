package com.datasync.example.producer.mapper;

import com.datasync.example.producer.bus.ExampleProduct;
import com.datasync.example.producer.entity.ProductEntity;
import com.datasync.starter.domain.TenantSnapshotReader;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.Collection;
import java.util.List;

/**
 * 商品业务表访问。继承 {@code TenantSnapshotReader} 后须在 XML 中实现四条快照查询。
 * {@code selectSnapshots} 按主键读整行，不能过滤已逻辑删除的记录。
 *
 * @author yuan686
 */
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
