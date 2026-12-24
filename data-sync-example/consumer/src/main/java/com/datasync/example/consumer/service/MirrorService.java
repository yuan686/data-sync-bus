package com.datasync.example.consumer.service;

import com.datasync.example.consumer.mapper.MirrorMapper;
import com.datasync.example.consumer.vo.ProductMirrorVO;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class MirrorService {

    private final MirrorMapper mapper;

    public MirrorService(MirrorMapper mapper) {
        this.mapper = mapper;
    }

    public List<ProductMirrorVO> listProducts() {
        return mapper.listProducts();
    }
}
