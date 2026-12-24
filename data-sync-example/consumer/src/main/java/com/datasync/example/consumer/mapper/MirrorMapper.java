package com.datasync.example.consumer.mapper;

import com.datasync.example.consumer.vo.ProductMirrorVO;
import org.apache.ibatis.annotations.Mapper;

import java.util.List;

@Mapper
public interface MirrorMapper {

    List<ProductMirrorVO> listProducts();
}
