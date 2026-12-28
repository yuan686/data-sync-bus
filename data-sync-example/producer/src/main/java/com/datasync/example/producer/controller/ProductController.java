package com.datasync.example.producer.controller;

import com.datasync.example.common.ApiResponse;
import com.datasync.example.common.PageQuery;
import com.datasync.example.common.PageVO;
import com.datasync.example.common.RoutePathConst;
import com.datasync.example.common.TenantContext;
import com.datasync.example.producer.dto.ProductWriteRequest;
import com.datasync.example.producer.service.ProductService;
import com.datasync.example.producer.vo.ProductVO;
import jakarta.validation.Valid;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 提供商品业务接口。租户身份一律从认证上下文取得。
 *
 * @author yuan686
 */
@RestController
@RequestMapping(RoutePathConst.PRODUCTS)
@Validated
public class ProductController {

    private final ProductService service;

    public ProductController(ProductService service) {
        this.service = service;
    }

    /**
     * 新增商品并登记总线变更。
     *
     * @param request 商品写入参数
     * @return 新增后的商品
     */
    @PostMapping
    public ApiResponse<ProductVO> createProduct(@Valid @RequestBody ProductWriteRequest request) {
        return ApiResponse.ok(service.createProduct(TenantContext.requireTenantId(), request));
    }

    /**
     * 修改商品并登记总线变更。
     *
     * @param id 商品主键
     * @param request 商品写入参数
     * @return 修改后的商品
     */
    @PutMapping("/{id}")
    public ApiResponse<ProductVO> updateProduct(@PathVariable long id, @Valid @RequestBody ProductWriteRequest request) {
        return ApiResponse.ok(service.updateProduct(TenantContext.requireTenantId(), id, request));
    }

    /**
     * 逻辑删除商品并发布 DELETE 变更。
     *
     * @param id 商品主键
     * @return 空响应
     */
    @DeleteMapping("/{id}")
    public ApiResponse<Void> deleteProduct(@PathVariable long id) {
        service.deleteProduct(TenantContext.requireTenantId(), id);
        return ApiResponse.ok(null);
    }

    /**
     * 按主键查询当前租户的商品。
     *
     * @param id 商品主键
     * @return 商品视图
     */
    @GetMapping("/{id}")
    public ApiResponse<ProductVO> getProduct(@PathVariable long id) {
        return ApiResponse.ok(service.getProduct(TenantContext.requireTenantId(), id));
    }

    /**
     * 分页查询当前租户的商品。
     *
     * @param query 分页条件
     * @return 商品分页结果
     */
    @GetMapping
    public ApiResponse<PageVO<ProductVO>> pageProducts(@Valid @ModelAttribute PageQuery query) {
        return ApiResponse.ok(service.pageProducts(TenantContext.requireTenantId(), query));
    }
}
