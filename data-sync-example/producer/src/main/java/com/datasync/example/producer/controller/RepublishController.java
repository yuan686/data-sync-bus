package com.datasync.example.producer.controller;

import com.datasync.common.republish.RepublishBatchView;
import com.datasync.example.common.ApiResponse;
import com.datasync.example.common.RoutePathConst;
import com.datasync.example.common.TenantContext;
import com.datasync.example.producer.bus.ManualRepublishService;
import com.datasync.example.producer.bus.RepublishCommand;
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

/**
 * 示例手动重发接口。租户身份从认证上下文取得，不接受客户端传入。
 *
 * @author yuan686
 */
@RestController
@RequestMapping(RoutePathConst.REPUBLISH)
@Validated
public class RepublishController {

    private final ManualRepublishService service;

    public RepublishController(ManualRepublishService service) {
        this.service = service;
    }

    /**
     * 按认证租户创建手动重发批次。
     *
     * @param command 数据域选择参数
     * @return 各数据域创建的批次列表
     */
    @PostMapping
    public ApiResponse<List<RepublishBatchView>> createRepublishBatches(@Valid @RequestBody RepublishCommand command) {
        return ApiResponse.ok(service.createRepublishBatches(TenantContext.requireTenantId(), command));
    }

    /**
     * 查询当前租户下的重发批次进度。
     *
     * @param batchId 批次主键
     * @param domain 数据域，可选
     * @return 重发批次视图
     */
    @GetMapping("/{batchId}")
    public ApiResponse<RepublishBatchView> getRepublishBatch(@PathVariable long batchId,
                                                             @RequestParam(required = false) String domain) {
        return ApiResponse.ok(service.getRepublishBatch(batchId, TenantContext.requireTenantId(), domain));
    }
}
