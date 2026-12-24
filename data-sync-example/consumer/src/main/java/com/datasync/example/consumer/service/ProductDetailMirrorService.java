package com.datasync.example.consumer.service;

import com.datasync.example.consumer.mapper.ProductDetailMirrorMapper;
import com.datasync.example.consumer.vo.ProductDetailMirrorVO;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * 查询商品详情镜像表。详情来自 Kafka 完整快照，查询结果应包含标题和正文。
 *
 * @author yuan686
 */
@Service
public class ProductDetailMirrorService {

    private final ProductDetailMirrorMapper mapper;

    public ProductDetailMirrorService(ProductDetailMirrorMapper mapper) {
        this.mapper = mapper;
    }

    public List<ProductDetailMirrorVO> listDetails() {
        return mapper.listDetails();
    }
}
