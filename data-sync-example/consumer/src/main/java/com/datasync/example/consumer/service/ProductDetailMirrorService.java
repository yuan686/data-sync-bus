package com.datasync.example.consumer.service;

import com.datasync.example.common.PageQuery;
import com.datasync.example.common.PageVO;
import com.datasync.example.consumer.vo.ProductDetailMirrorVO;

/**
 * 商品详情镜像查询服务接口。
 *
 * @author yuan686
 */
public interface ProductDetailMirrorService {

    /**
     * 分页查询当前租户下的商品详情镜像。
     *
     * @param tenantId 认证后的租户 ID
     * @param query 分页条件
     * @return 详情镜像分页结果
     */
    PageVO<ProductDetailMirrorVO> pageProductDetails(long tenantId, PageQuery query);
}
