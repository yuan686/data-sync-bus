package com.datasync.example.producer.mapper;

import com.datasync.example.producer.bus.ExampleProductDetail;
import com.datasync.example.producer.entity.ProductDetailEntity;
import com.datasync.starter.domain.TenantSnapshotReader;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * 商品详情业务表访问。继承 {@code TenantSnapshotReader} 后须实现四条快照查询。
 * ID 模式提交后 relay 也会调用 {@code selectSnapshots} 回查完整行。
 *
 * @author yuan686
 */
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
