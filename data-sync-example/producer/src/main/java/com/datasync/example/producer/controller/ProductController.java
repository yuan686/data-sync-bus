package com.datasync.example.producer.controller;

import com.datasync.example.producer.common.ApiResponse;
import com.datasync.example.producer.dto.ProductQuery;
import com.datasync.example.producer.dto.ProductWriteRequest;
import com.datasync.example.producer.service.ProductService;
import com.datasync.example.producer.vo.PageVO;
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
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * 提供商品业务接口。
 *
 * @author yuan686
 */
@RestController
@RequestMapping("/api/v1/products")
@Validated
public class ProductController {

    private final ProductService service;

    public ProductController(ProductService service) {
        this.service = service;
    }

    @PostMapping
    public ApiResponse<ProductVO> create(@Valid @RequestBody ProductWriteRequest request) {
        return ApiResponse.ok(service.create(request));
    }

    @PutMapping("/{id}")
    public ApiResponse<ProductVO> update(@PathVariable long id, @Valid @RequestBody ProductWriteRequest request) {
        return ApiResponse.ok(service.update(id, request));
    }

    @DeleteMapping("/{id}")
    public ApiResponse<Void> delete(@PathVariable long id, @RequestParam long tenantId) {
        service.delete(id, tenantId);
        return ApiResponse.ok(null);
    }

    @GetMapping("/{id}")
    public ApiResponse<ProductVO> get(@PathVariable long id, @RequestParam long tenantId) {
        return ApiResponse.ok(service.get(id, tenantId));
    }

    @GetMapping
    public ApiResponse<PageVO<ProductVO>> page(@Valid @ModelAttribute ProductQuery query) {
        return ApiResponse.ok(service.page(query));
    }
}
