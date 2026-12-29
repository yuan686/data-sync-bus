package com.datasync.example.producer.service;

import com.datasync.common.envelope.Operation;
import com.datasync.example.common.ApiException;
import com.datasync.example.common.PageQuery;
import com.datasync.example.common.PageVO;
import com.datasync.example.producer.bus.ExampleProductDetail;
import com.datasync.example.producer.dto.ProductDetailWriteRequest;
import com.datasync.example.producer.entity.ProductDetailEntity;
import com.datasync.example.producer.mapper.ProductDetailMapper;
import com.datasync.example.producer.vo.ProductDetailVO;
import com.datasync.starter.outbox.ChangePublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * 商品详情服务实现。写方法内先落业务表，再在同一事务内按 ID 模式登记主键。
 *
 * @author yuan686
 */
@Service
public class ProductDetailServiceImpl implements ProductDetailService {

    private final ProductDetailMapper mapper;
    private final ChangePublisher publisher;

    public ProductDetailServiceImpl(ProductDetailMapper mapper, ChangePublisher publisher) {
        this.mapper = mapper;
        this.publisher = publisher;
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public ProductDetailVO createProductDetail(long tenantId, ProductDetailWriteRequest request) {
        mapper.insert(toEntity(tenantId, request));
        publisher.publish(ExampleProductDetail.DETAIL, tenantId, List.of(request.id()), Operation.CREATE);
        return getProductDetail(tenantId, request.id());
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public ProductDetailVO updateProductDetail(long tenantId, long id, ProductDetailWriteRequest request) {
        if (!request.id().equals(id)) {
            throw ApiException.invalid("路径主键与请求主键不一致");
        }
        if (mapper.update(toEntity(tenantId, request)) == 0) {
            throw ApiException.notFound("商品详情不存在或不属于当前租户: id=" + id + ", tenantId=" + tenantId);
        }
        publisher.publish(ExampleProductDetail.DETAIL, tenantId, List.of(id), Operation.UPDATE);
        return getProductDetail(tenantId, id);
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void deleteProductDetail(long tenantId, long id) {
        if (mapper.logicalDelete(id, tenantId) == 0) {
            throw ApiException.notFound("商品详情不存在或不属于当前租户: id=" + id + ", tenantId=" + tenantId);
        }
        publisher.delete(ExampleProductDetail.DETAIL, tenantId, List.of(id));
    }

    @Override
    @Transactional(readOnly = true)
    public ProductDetailVO getProductDetail(long tenantId, long id) {
        ProductDetailEntity entity = mapper.selectByIdAndTenant(id, tenantId);
        if (entity == null) {
            throw ApiException.notFound("商品详情不存在或不属于当前租户: id=" + id + ", tenantId=" + tenantId);
        }
        return ProductDetailVO.from(entity);
    }

    @Override
    @Transactional(readOnly = true)
    public PageVO<ProductDetailVO> pageProductDetails(long tenantId, PageQuery query) {
        List<ProductDetailVO> rows = mapper.pageByTenant(tenantId, query.offset(), query.pageSize())
                .stream().map(ProductDetailVO::from).toList();
        return new PageVO<>(mapper.countByTenant(tenantId), query.pageNo(), query.pageSize(), rows);
    }

    private ProductDetailEntity toEntity(long tenantId, ProductDetailWriteRequest request) {
        ProductDetailEntity entity = new ProductDetailEntity();
        entity.setId(request.id());
        entity.setTenantId(tenantId);
        entity.setProductId(request.productId());
        entity.setTitle(request.title());
        entity.setContent(request.content());
        return entity;
    }
}
