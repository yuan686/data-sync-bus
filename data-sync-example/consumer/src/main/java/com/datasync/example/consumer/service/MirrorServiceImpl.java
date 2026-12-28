package com.datasync.example.consumer.service;

import com.datasync.example.common.PageQuery;
import com.datasync.example.common.PageVO;
import com.datasync.example.consumer.mapper.MirrorMapper;
import com.datasync.example.consumer.vo.ProductMirrorVO;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * 商品镜像查询服务实现。示例直接读镜像；真实业务若依赖全集，应先注入 {@code DataSyncConsumers}
 * 并判断 {@code SyncStatus.isCaughtUp()}。
 *
 * @author yuan686
 */
@Service
public class MirrorServiceImpl implements MirrorService {

    private final MirrorMapper mapper;

    public MirrorServiceImpl(MirrorMapper mapper) {
        this.mapper = mapper;
    }

    @Override
    public PageVO<ProductMirrorVO> pageProducts(long tenantId, PageQuery query) {
        List<ProductMirrorVO> rows = mapper.pageByTenant(tenantId, query.offset(), query.pageSize());
        return new PageVO<>(mapper.countByTenant(tenantId), query.pageNo(), query.pageSize(), rows);
    }
}
