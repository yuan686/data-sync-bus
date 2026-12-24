package com.datasync.common.republish;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

/**
 * 查询重发批次进度的条件。
 */
@Data
@Schema(description = "重发批次查询条件")
public class RepublishQuery {

    @NotNull
    @Schema(description = "批次主键")
    private Long batchId;

    @Schema(description = "数据域。不传时使用本进程默认域")
    private String domain;
}
