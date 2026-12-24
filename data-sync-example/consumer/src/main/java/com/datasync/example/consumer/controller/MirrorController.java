package com.datasync.example.consumer.controller;

import com.datasync.example.consumer.common.ApiResponse;
import com.datasync.example.consumer.service.MirrorService;
import com.datasync.example.consumer.vo.ProductMirrorVO;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * 提供商品镜像查询接口。
 *
 * @author yuan686
 */
@RestController
@RequestMapping("/api/v1/products")
public class MirrorController {

    private final MirrorService service;

    public MirrorController(MirrorService service) {
        this.service = service;
    }

    @GetMapping
    public ApiResponse<List<ProductMirrorVO>> listProducts() {
        return ApiResponse.ok(service.listProducts());
    }
}
