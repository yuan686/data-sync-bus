package com.datasync.example.producer.service;

import com.datasync.common.Operation;
import com.datasync.example.producer.bus.ExampleProductDetail;
import com.datasync.example.producer.common.ApiException;
import com.datasync.example.producer.dto.ProductDetailQuery;
import com.datasync.example.producer.dto.ProductDetailWriteRequest;
import com.datasync.example.producer.entity.ProductDetailEntity;
import com.datasync.example.producer.mapper.ProductDetailMapper;
import com.datasync.example.producer.vo.PageVO;
import com.datasync.example.producer.vo.ProductDetailVO;
import com.datasync.starter.outbox.ChangePublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * 商品详情写方法内先落业务表，再在同一事务内按 ID 模式登记主键。
 *
 * @author yuan686
 */
@Service
public class ProductDetailService {

    private final ProductDetailMapper mapper;
    private final ChangePublisher publisher;

    public ProductDetailService(ProductDetailMapper mapper, ChangePublisher publisher) {
        this.mapper = mapper;
        this.publisher = publisher;
    }

    @Transactional(rollbackFor = Exception.class)
    public ProductDetailVO create(ProductDetailWriteRequest request) {
        mapper.insert(toEntity(request));
        publisher.publish(ExampleProductDetail.DETAIL, request.tenantId(), List.of(request.id()), Operation.CREATE);
        return get(request.id(), request.tenantId());
    }

    @Transactional(rollbackFor = Exception.class)
    public ProductDetailVO update(long id, ProductDetailWriteRequest request) {
        if (!request.id().equals(id)) {
            throw ApiException.invalid("路径主键与请求主键不一致");
        }
        if (mapper.update(toEntity(request)) == 0) {
            throw ApiException.notFound("商品详情不存在或不属于当前租户: id=" + id + ", tenantId=" + request.tenantId());
        }
        publisher.publish(ExampleProductDetail.DETAIL, request.tenantId(), List.of(id), Operation.UPDATE);
        return get(id, request.tenantId());
    }

    @Transactional(rollbackFor = Exception.class)
    public void delete(long id, long tenantId) {
        if (mapper.logicalDelete(id, tenantId) == 0) {
            throw ApiException.notFound("商品详情不存在或不属于当前租户: id=" + id + ", tenantId=" + tenantId);
        }
        publisher.delete(ExampleProductDetail.DETAIL, tenantId, List.of(id));
    }

    @Transactional(readOnly = true)
    public ProductDetailVO get(long id, long tenantId) {
        ProductDetailEntity entity = mapper.selectByIdAndTenant(id, tenantId);
        if (entity == null) {
            throw ApiException.notFound("商品详情不存在或不属于当前租户: id=" + id + ", tenantId=" + tenantId);
        }
        return ProductDetailVO.from(entity);
    }

    @Transactional(readOnly = true)
    public PageVO<ProductDetailVO> page(ProductDetailQuery query) {
        int offset = (query.pageNo() - 1) * query.pageSize();
        List<ProductDetailVO> rows = mapper.pageByTenant(query.tenantId(), offset, query.pageSize())
                .stream().map(ProductDetailVO::from).toList();
        return new PageVO<>(mapper.countByTenant(query.tenantId()), query.pageNo(), query.pageSize(), rows);
    }

    private ProductDetailEntity toEntity(ProductDetailWriteRequest request) {
        ProductDetailEntity entity = new ProductDetailEntity();
        entity.setId(request.id());
        entity.setTenantId(request.tenantId());
        entity.setProductId(request.productId());
        entity.setTitle(request.title());
        entity.setContent(request.content());
        return entity;
    }
}
