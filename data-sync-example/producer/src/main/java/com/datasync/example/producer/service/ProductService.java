package com.datasync.example.producer.service;

import com.datasync.common.Operation;
import com.datasync.example.producer.bus.ExampleProduct;
import com.datasync.example.producer.common.ApiException;
import com.datasync.example.producer.dto.ProductQuery;
import com.datasync.example.producer.dto.ProductWriteRequest;
import com.datasync.example.producer.entity.ProductEntity;
import com.datasync.example.producer.mapper.ProductMapper;
import com.datasync.example.producer.vo.PageVO;
import com.datasync.example.producer.vo.ProductVO;
import com.datasync.starter.outbox.ChangePublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/** 业务写方法内先落业务表，再在同一事务内登记总线变更。 */
@Service
public class ProductService {

    private final ProductMapper mapper;
    private final ChangePublisher publisher;

    public ProductService(ProductMapper mapper, ChangePublisher publisher) {
        this.mapper = mapper;
        this.publisher = publisher;
    }

    @Transactional(rollbackFor = Exception.class)
    public ProductVO create(ProductWriteRequest request) {
        mapper.insert(toEntity(request));
        publisher.publish(ExampleProduct.PRODUCT, request.tenantId(), List.of(request.id()), Operation.CREATE);
        return get(request.id(), request.tenantId());
    }

    @Transactional(rollbackFor = Exception.class)
    public ProductVO update(long id, ProductWriteRequest request) {
        if (!request.id().equals(id)) {
            throw ApiException.invalid("路径主键与请求主键不一致");
        }
        if (mapper.update(toEntity(request)) == 0) {
            throw ApiException.notFound("商品不存在或不属于当前租户: id=" + id + ", tenantId=" + request.tenantId());
        }
        publisher.publish(ExampleProduct.PRODUCT, request.tenantId(), List.of(id), Operation.UPDATE);
        return get(id, request.tenantId());
    }

    @Transactional(rollbackFor = Exception.class)
    public void delete(long id, long tenantId) {
        if (mapper.logicalDelete(id, tenantId) == 0) {
            throw ApiException.notFound("商品不存在或不属于当前租户: id=" + id + ", tenantId=" + tenantId);
        }
        publisher.delete(ExampleProduct.PRODUCT, tenantId, List.of(id));
    }

    @Transactional(readOnly = true)
    public ProductVO get(long id, long tenantId) {
        ProductEntity entity = mapper.selectByIdAndTenant(id, tenantId);
        if (entity == null) {
            throw ApiException.notFound("商品不存在或不属于当前租户: id=" + id + ", tenantId=" + tenantId);
        }
        return ProductVO.from(entity);
    }

    @Transactional(readOnly = true)
    public PageVO<ProductVO> page(ProductQuery query) {
        int offset = (query.pageNo() - 1) * query.pageSize();
        List<ProductVO> rows = mapper.pageByTenant(query.tenantId(), offset, query.pageSize())
                .stream().map(ProductVO::from).toList();
        return new PageVO<>(mapper.countByTenant(query.tenantId()), query.pageNo(), query.pageSize(), rows);
    }

    private ProductEntity toEntity(ProductWriteRequest request) {
        ProductEntity entity = new ProductEntity();
        entity.setId(request.id());
        entity.setTenantId(request.tenantId());
        entity.setName(request.name());
        entity.setPrice(request.price());
        entity.setCounter(request.counter() == null ? 0 : request.counter());
        return entity;
    }
}
