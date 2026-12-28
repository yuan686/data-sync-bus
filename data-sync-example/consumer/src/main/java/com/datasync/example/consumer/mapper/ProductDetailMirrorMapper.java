package com.datasync.example.consumer.mapper;

import com.datasync.example.consumer.vo.ProductDetailMirrorVO;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.List;

/**
 * 商品详情镜像的数据访问接口。
 *
 * @author yuan686
 */
@Mapper
public interface ProductDetailMirrorMapper {

    /**
     * 按租户分页查询商品详情镜像。
     *
     * @param tenantId 认证后的租户 ID
     * @param offset 分页偏移量
     * @param limit 每页条数
     * @return 当前页详情镜像
     */
    List<ProductDetailMirrorVO> pageByTenant(@Param("tenantId") long tenantId,
                                             @Param("offset") int offset, @Param("limit") int limit);

    /**
     * 统计当前租户下未逻辑删除的商品详情镜像条数。
     *
     * @param tenantId 认证后的租户 ID
     * @return 详情镜像总数
     */
    long countByTenant(@Param("tenantId") long tenantId);
}
