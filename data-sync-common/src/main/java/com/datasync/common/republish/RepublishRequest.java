package com.datasync.common.republish;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Size;
import lombok.Data;

import java.util.List;

/**
 * 手动发起全量重发的请求。租户从登录上下文获取，不接受客户端传入。
 */
@Data
@Schema(description = "手动全量重发请求")
public class RepublishRequest {

    @Size(max = 500)
    @Schema(description = "范围主键列表，为空表示当前租户全部范围")
    private List<Long> scopeIds;

    @Schema(description = "是否仅在夜间窗口执行，默认 true")
    private Boolean nightOnly;

    @Schema(description = "数据域。不传时使用本进程默认域")
    private String domain;
}
