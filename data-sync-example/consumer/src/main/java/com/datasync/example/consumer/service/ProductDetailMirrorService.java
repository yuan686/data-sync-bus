package com.datasync.example.consumer.service;

import com.datasync.example.consumer.mapper.ProductDetailMirrorMapper;
import com.datasync.example.consumer.vo.ProductDetailMirrorVO;
import org.springframework.stereotype.Service;

import java.util.List;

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
