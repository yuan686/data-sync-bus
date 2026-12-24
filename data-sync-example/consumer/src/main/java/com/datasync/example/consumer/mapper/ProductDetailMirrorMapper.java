package com.datasync.example.consumer.mapper;

import com.datasync.example.consumer.vo.ProductDetailMirrorVO;
import org.apache.ibatis.annotations.Mapper;

import java.util.List;

@Mapper
public interface ProductDetailMirrorMapper {

    List<ProductDetailMirrorVO> listDetails();
}
