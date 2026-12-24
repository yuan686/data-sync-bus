package com.datasync.example.consumer.mapper;

import com.datasync.example.consumer.vo.ProductMirrorVO;
import org.apache.ibatis.annotations.Mapper;

import java.util.List;

/**
 * 商品镜像的数据访问接口。
 *
 * @author yuan686
 */
@Mapper
public interface MirrorMapper {

    List<ProductMirrorVO> listProducts();
}
