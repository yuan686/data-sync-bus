package com.datasync.example.producer.controller;

import com.datasync.common.republish.RepublishBatchView;
import com.datasync.common.republish.RepublishQuery;
import com.datasync.common.republish.RepublishRequest;
import com.datasync.example.producer.ExampleProduct;
import com.datasync.example.producer.common.ApiResponse;
import com.datasync.example.producer.dto.RepublishCommand;
import com.datasync.starter.domain.DomainRegistry;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/republish")
public class RepublishController {

    private final DomainRegistry registry;

    public RepublishController(DomainRegistry registry) {
        this.registry = registry;
    }

    @PostMapping
    public ApiResponse<RepublishBatchView> create(@Valid @RequestBody RepublishCommand command) {
        String domain = ExampleProduct.PRODUCT.name();
        RepublishRequest request = new RepublishRequest();
        request.setDomain(domain);
        request.setNightOnly(false);
        return ApiResponse.ok(registry.republishService(domain).createManual(command.tenantId(), request));
    }

    @GetMapping("/{batchId}")
    public ApiResponse<RepublishBatchView> get(@PathVariable long batchId, @RequestParam long tenantId) {
        String domain = ExampleProduct.PRODUCT.name();
        RepublishQuery query = new RepublishQuery();
        query.setBatchId(batchId);
        query.setDomain(domain);
        return ApiResponse.ok(registry.republishService(domain).get(tenantId, query));
    }
}
