package com.datasync.example.consumer.mapper;

import com.datasync.example.consumer.vo.ProductDetailMirrorVO;
import org.apache.ibatis.annotations.Mapper;

import java.util.List;

/**
 * 商品详情镜像的数据访问接口。
 *
 * @author yuan686
 */
@Mapper
public interface ProductDetailMirrorMapper {

    List<ProductDetailMirrorVO> listDetails();
}
