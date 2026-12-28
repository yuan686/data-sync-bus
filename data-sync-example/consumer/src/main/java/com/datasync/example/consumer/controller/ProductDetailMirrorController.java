package com.datasync.example.consumer.controller;

import com.datasync.example.common.ApiResponse;
import com.datasync.example.common.PageQuery;
import com.datasync.example.common.PageVO;
import com.datasync.example.common.RoutePathConst;
import com.datasync.example.common.TenantContext;
import com.datasync.example.consumer.service.ProductDetailMirrorService;
import com.datasync.example.consumer.vo.ProductDetailMirrorVO;
import jakarta.validation.Valid;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.ModelAttribute;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * 提供商品详情镜像分页查询接口。租户身份一律从认证上下文取得。
 *
 * @author yuan686
 */
@RestController
@RequestMapping(RoutePathConst.PRODUCT_DETAILS)
@Validated
public class ProductDetailMirrorController {

    private final ProductDetailMirrorService service;

    public ProductDetailMirrorController(ProductDetailMirrorService service) {
        this.service = service;
    }

    /**
     * 分页查询当前租户的商品详情镜像。
     *
     * @param query 分页条件
     * @return 详情镜像分页结果
     */
    @GetMapping
    public ApiResponse<PageVO<ProductDetailMirrorVO>> pageProductDetails(@Valid @ModelAttribute PageQuery query) {
        return ApiResponse.ok(service.pageProductDetails(TenantContext.requireTenantId(), query));
    }
}
