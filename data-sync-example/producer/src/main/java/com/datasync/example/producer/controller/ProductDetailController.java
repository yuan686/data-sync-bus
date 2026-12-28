package com.datasync.example.producer.controller;

import com.datasync.example.common.ApiResponse;
import com.datasync.example.common.PageQuery;
import com.datasync.example.common.PageVO;
import com.datasync.example.common.RoutePathConst;
import com.datasync.example.common.TenantContext;
import com.datasync.example.producer.dto.ProductDetailWriteRequest;
import com.datasync.example.producer.service.ProductDetailService;
import com.datasync.example.producer.vo.ProductDetailVO;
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
 * 提供商品详情业务接口。租户身份一律从认证上下文取得。
 *
 * @author yuan686
 */
@RestController
@RequestMapping(RoutePathConst.PRODUCT_DETAILS)
@Validated
public class ProductDetailController {

    private final ProductDetailService service;

    public ProductDetailController(ProductDetailService service) {
        this.service = service;
    }

    /**
     * 新增商品详情并登记总线主键。
     *
     * @param request 详情写入参数
     * @return 新增后的详情
     */
    @PostMapping
    public ApiResponse<ProductDetailVO> createProductDetail(@Valid @RequestBody ProductDetailWriteRequest request) {
        return ApiResponse.ok(service.createProductDetail(TenantContext.requireTenantId(), request));
    }

    /**
     * 修改商品详情并登记总线主键。
     *
     * @param id 详情主键
     * @param request 详情写入参数
     * @return 修改后的详情
     */
    @PutMapping("/{id}")
    public ApiResponse<ProductDetailVO> updateProductDetail(@PathVariable long id,
                                                            @Valid @RequestBody ProductDetailWriteRequest request) {
        return ApiResponse.ok(service.updateProductDetail(TenantContext.requireTenantId(), id, request));
    }

    /**
     * 逻辑删除详情并发布 DELETE 变更。
     *
     * @param id 详情主键
     * @return 空响应
     */
    @DeleteMapping("/{id}")
    public ApiResponse<Void> deleteProductDetail(@PathVariable long id) {
        service.deleteProductDetail(TenantContext.requireTenantId(), id);
        return ApiResponse.ok(null);
    }

    /**
     * 按主键查询当前租户的商品详情。
     *
     * @param id 详情主键
     * @return 详情视图
     */
    @GetMapping("/{id}")
    public ApiResponse<ProductDetailVO> getProductDetail(@PathVariable long id) {
        return ApiResponse.ok(service.getProductDetail(TenantContext.requireTenantId(), id));
    }

    /**
     * 分页查询当前租户的商品详情。
     *
     * @param query 分页条件
     * @return 详情分页结果
     */
    @GetMapping
    public ApiResponse<PageVO<ProductDetailVO>> pageProductDetails(@Valid @ModelAttribute PageQuery query) {
        return ApiResponse.ok(service.pageProductDetails(TenantContext.requireTenantId(), query));
    }
}
