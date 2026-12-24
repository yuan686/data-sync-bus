package com.datasync.example.consumer.service;

import com.datasync.example.consumer.mapper.MirrorMapper;
import com.datasync.example.consumer.vo.ProductMirrorVO;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * 查询商品镜像表。示例直接读镜像；真实业务若依赖全集，应先注入 {@code DataSyncConsumers}
 * 并判断 {@code SyncStatus.isCaughtUp()}。
 *
 * @author yuan686
 */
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
