package com.datasync.common.republish;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 重发批次及其进度视图。
 */
@Data
@Schema(description = "重发批次进度")
public class RepublishBatchView {

    private Long batchId;
    private String domain;
    private String triggerType;
    private List<Long> scopeIds;
    private Boolean nightOnly;
    private String status;
    private Long totalCount;
    private Long writtenCount;
    private String lastError;
    private LocalDateTime startedTime;
    private LocalDateTime finishedTime;
    private LocalDateTime createdTime;
}
