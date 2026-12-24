package com.datasync.common.republish;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.Data;

/**
 * 查询重发批次进度的条件。
 *
 * <p>租户由接入服务从登录上下文取得后另行传入，不放在本对象中。</p>
 *
 * @author yuan686
 */
@Data
@Schema(description = "重发批次查询条件")
public class RepublishQuery {

    /** 批次主键，必填。 */
    @NotNull
    @Schema(description = "批次主键")
    private Long batchId;

    /** 数据域。不传时使用本进程默认域。 */
    @Schema(description = "数据域。不传时使用本进程默认域")
    private String domain;
}
