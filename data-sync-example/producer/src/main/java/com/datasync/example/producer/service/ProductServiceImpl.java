package com.datasync.example.producer.service;

import com.datasync.common.envelope.Operation;
import com.datasync.example.common.ApiException;
import com.datasync.example.common.PageQuery;
import com.datasync.example.common.PageVO;
import com.datasync.example.producer.bus.ExampleProduct;
import com.datasync.example.producer.dto.ProductWriteRequest;
import com.datasync.example.producer.entity.ProductEntity;
import com.datasync.example.producer.mapper.ProductMapper;
import com.datasync.example.producer.vo.ProductVO;
import com.datasync.starter.outbox.ChangePublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

/**
 * 商品业务写入实现。写方法标注真实事务：先落业务表，再在同一事务内调用 {@code ChangePublisher}。
 * 本域为 PAYLOAD，starter 会在提交前按主键读取最终快照。
 *
 * @author yuan686
 */
@Service
public class ProductServiceImpl implements ProductService {

    private final ProductMapper mapper;
    private final ChangePublisher publisher;

    public ProductServiceImpl(ProductMapper mapper, ChangePublisher publisher) {
        this.mapper = mapper;
        this.publisher = publisher;
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public ProductVO createProduct(long tenantId, ProductWriteRequest request) {
        mapper.insert(toEntity(tenantId, request));
        publisher.publish(ExampleProduct.PRODUCT, tenantId, List.of(request.id()), Operation.CREATE);
        return getProduct(tenantId, request.id());
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public ProductVO updateProduct(long tenantId, long id, ProductWriteRequest request) {
        if (!request.id().equals(id)) {
            throw ApiException.invalid("路径主键与请求主键不一致");
        }
        if (mapper.update(toEntity(tenantId, request)) == 0) {
            throw ApiException.notFound("商品不存在或不属于当前租户: id=" + id + ", tenantId=" + tenantId);
        }
        publisher.publish(ExampleProduct.PRODUCT, tenantId, List.of(id), Operation.UPDATE);
        return getProduct(tenantId, id);
    }

    @Override
    @Transactional(rollbackFor = Exception.class)
    public void deleteProduct(long tenantId, long id) {
        if (mapper.logicalDelete(id, tenantId) == 0) {
            throw ApiException.notFound("商品不存在或不属于当前租户: id=" + id + ", tenantId=" + tenantId);
        }
        publisher.delete(ExampleProduct.PRODUCT, tenantId, List.of(id));
    }

    @Override
    @Transactional(readOnly = true)
    public ProductVO getProduct(long tenantId, long id) {
        ProductEntity entity = mapper.selectByIdAndTenant(id, tenantId);
        if (entity == null) {
            throw ApiException.notFound("商品不存在或不属于当前租户: id=" + id + ", tenantId=" + tenantId);
        }
        return ProductVO.from(entity);
    }

    @Override
    @Transactional(readOnly = true)
    public PageVO<ProductVO> pageProducts(long tenantId, PageQuery query) {
        List<ProductVO> rows = mapper.pageByTenant(tenantId, query.offset(), query.pageSize())
                .stream().map(ProductVO::from).toList();
        return new PageVO<>(mapper.countByTenant(tenantId), query.pageNo(), query.pageSize(), rows);
    }

    private ProductEntity toEntity(long tenantId, ProductWriteRequest request) {
        ProductEntity entity = new ProductEntity();
        entity.setId(request.id());
        entity.setTenantId(tenantId);
        entity.setName(request.name());
        entity.setPrice(request.price());
        entity.setCounter(request.counter() == null ? 0 : request.counter());
        return entity;
    }
}
