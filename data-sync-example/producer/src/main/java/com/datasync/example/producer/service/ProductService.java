package com.datasync.example.producer.service;

import com.datasync.example.common.PageQuery;
import com.datasync.example.common.PageVO;
import com.datasync.example.producer.dto.ProductWriteRequest;
import com.datasync.example.producer.vo.ProductVO;

/**
 * 商品业务服务接口，租户身份由调用方从认证上下文取得并传入。
 *
 * @author yuan686
 */
public interface ProductService {

    /**
     * 新增商品并在同一事务内登记总线变更。
     *
     * @param tenantId 认证后的租户 ID
     * @param request 商品写入参数
     * @return 新增后的商品视图
     */
    ProductVO createProduct(long tenantId, ProductWriteRequest request);

    /**
     * 修改商品并在同一事务内登记总线变更。
     *
     * @param tenantId 认证后的租户 ID
     * @param id 商品主键
     * @param request 商品写入参数
     * @return 修改后的商品视图
     */
    ProductVO updateProduct(long tenantId, long id, ProductWriteRequest request);

    /**
     * 逻辑删除商品并发布 DELETE 变更。
     *
     * @param tenantId 认证后的租户 ID
     * @param id 商品主键
     */
    void deleteProduct(long tenantId, long id);

    /**
     * 按主键与租户查询单个商品。
     *
     * @param tenantId 认证后的租户 ID
     * @param id 商品主键
     * @return 商品视图
     */
    ProductVO getProduct(long tenantId, long id);

    /**
     * 分页查询当前租户下的商品。
     *
     * @param tenantId 认证后的租户 ID
     * @param query 分页条件
     * @return 商品分页结果
     */
    PageVO<ProductVO> pageProducts(long tenantId, PageQuery query);
}
