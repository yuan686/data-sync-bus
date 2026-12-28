package com.datasync.example.producer.service;

import com.datasync.example.common.PageQuery;
import com.datasync.example.common.PageVO;
import com.datasync.example.producer.dto.ProductDetailWriteRequest;
import com.datasync.example.producer.vo.ProductDetailVO;

/**
 * 商品详情业务服务接口，租户身份由调用方从认证上下文取得并传入。
 *
 * @author yuan686
 */
public interface ProductDetailService {

    /**
     * 新增商品详情并在同一事务内登记主键。
     *
     * @param tenantId 认证后的租户 ID
     * @param request 详情写入参数
     * @return 新增后的详情视图
     */
    ProductDetailVO createProductDetail(long tenantId, ProductDetailWriteRequest request);

    /**
     * 修改商品详情并在同一事务内登记主键。
     *
     * @param tenantId 认证后的租户 ID
     * @param id 详情主键
     * @param request 详情写入参数
     * @return 修改后的详情视图
     */
    ProductDetailVO updateProductDetail(long tenantId, long id, ProductDetailWriteRequest request);

    /**
     * 逻辑删除详情并发布 DELETE 变更。
     *
     * @param tenantId 认证后的租户 ID
     * @param id 详情主键
     */
    void deleteProductDetail(long tenantId, long id);

    /**
     * 按主键与租户查询单个详情。
     *
     * @param tenantId 认证后的租户 ID
     * @param id 详情主键
     * @return 详情视图
     */
    ProductDetailVO getProductDetail(long tenantId, long id);

    /**
     * 分页查询当前租户下的商品详情。
     *
     * @param tenantId 认证后的租户 ID
     * @param query 分页条件
     * @return 详情分页结果
     */
    PageVO<ProductDetailVO> pageProductDetails(long tenantId, PageQuery query);
}
