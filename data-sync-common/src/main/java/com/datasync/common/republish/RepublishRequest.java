package com.datasync.common.republish;

import com.datasync.common.support.BusConstants;

import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.Size;
import lombok.Data;

import java.util.List;

/**
 * 手动发起全量重发的请求。
 *
 * <p>租户不在本对象中传递。接入服务必须从登录上下文取得租户后再调用
 * {@code RepublishService.createManual}，不得信任客户端传入的租户。</p>
 *
 * @author yuan686
 */
@Data
@Schema(description = "手动全量重发请求")
public class RepublishRequest {

    /** 范围主键，最多 500 个；为空表示当前租户全部范围。租户级数据域不支持非空范围。 */
    @Size(max = BusConstants.MAX_SCOPE_IDS)
    @Schema(description = "范围主键列表，为空表示当前租户全部范围")
    private List<Long> scopeIds;

    /** 是否仅在夜间窗口执行。{@code null} 视为 true。 */
    @Schema(description = "是否仅在夜间窗口执行，默认 true")
    private Boolean nightOnly;

    /** 数据域。不传时使用本进程默认域；传入时必须与目标 {@code RepublishService} 所属域一致。 */
    @Schema(description = "数据域。不传时使用本进程默认域")
    private String domain;
}
