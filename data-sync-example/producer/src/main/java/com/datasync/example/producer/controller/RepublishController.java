package com.datasync.example.producer.controller;

import com.datasync.common.republish.RepublishBatchView;
import com.datasync.example.producer.common.ApiResponse;
import com.datasync.example.producer.dto.RepublishCommand;
import com.datasync.example.producer.service.ManualRepublishService;
import jakarta.validation.Valid;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/v1/republish")
@Validated
public class RepublishController {

    private final ManualRepublishService service;

    public RepublishController(ManualRepublishService service) {
        this.service = service;
    }

    @PostMapping
    public ApiResponse<List<RepublishBatchView>> create(@Valid @RequestBody RepublishCommand command) {
        return ApiResponse.ok(service.create(command));
    }

    @GetMapping("/{batchId}")
    public ApiResponse<RepublishBatchView> get(@PathVariable long batchId, @RequestParam long tenantId,
                                               @RequestParam(required = false) String domain) {
        return ApiResponse.ok(service.get(batchId, tenantId, domain));
    }
}
