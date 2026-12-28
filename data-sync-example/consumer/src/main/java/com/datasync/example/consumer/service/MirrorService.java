package com.datasync.example.consumer.service;

import com.datasync.example.common.PageQuery;
import com.datasync.example.common.PageVO;
import com.datasync.example.consumer.vo.ProductMirrorVO;

/**
 * 商品镜像查询服务接口。
 *
 * @author yuan686
 */
public interface MirrorService {

    /**
     * 分页查询当前租户下的商品镜像。
     *
     * @param tenantId 认证后的租户 ID
     * @param query 分页条件
     * @return 商品镜像分页结果
     */
    PageVO<ProductMirrorVO> pageProducts(long tenantId, PageQuery query);
}
