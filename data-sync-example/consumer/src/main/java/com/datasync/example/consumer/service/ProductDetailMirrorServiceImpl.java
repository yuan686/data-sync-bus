package com.datasync.example.consumer.service;

import com.datasync.example.common.PageQuery;
import com.datasync.example.common.PageVO;
import com.datasync.example.consumer.mapper.ProductDetailMirrorMapper;
import com.datasync.example.consumer.vo.ProductDetailMirrorVO;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * 商品详情镜像查询服务实现。详情来自 Kafka 完整快照，查询结果包含标题和正文。
 *
 * @author yuan686
 */
@Service
public class ProductDetailMirrorServiceImpl implements ProductDetailMirrorService {

    private final ProductDetailMirrorMapper mapper;

    public ProductDetailMirrorServiceImpl(ProductDetailMirrorMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public PageVO<ProductDetailMirrorVO> pageProductDetails(long tenantId, PageQuery query) {
        List<ProductDetailMirrorVO> rows = mapper.pageByTenant(tenantId, query.offset(), query.pageSize());
        return new PageVO<>(mapper.countByTenant(tenantId), query.pageNo(), query.pageSize(), rows);
    }
}
