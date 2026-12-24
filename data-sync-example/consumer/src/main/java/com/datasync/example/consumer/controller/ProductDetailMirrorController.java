package com.datasync.example.consumer.controller;

import com.datasync.example.consumer.common.ApiResponse;
import com.datasync.example.consumer.service.ProductDetailMirrorService;
import com.datasync.example.consumer.vo.ProductDetailMirrorVO;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * 提供商品详情镜像查询接口。
 *
 * @author yuan686
 */
@RestController
@RequestMapping("/api/v1/product-details")
public class ProductDetailMirrorController {

    private final ProductDetailMirrorService service;

    public ProductDetailMirrorController(ProductDetailMirrorService service) {
        this.service = service;
    }

    @GetMapping
    public ApiResponse<List<ProductDetailMirrorVO>> listDetails() {
        return ApiResponse.ok(service.listDetails());
    }
}
