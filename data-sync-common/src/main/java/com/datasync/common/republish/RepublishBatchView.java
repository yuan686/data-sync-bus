package com.datasync.common.republish;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.Data;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 重发批次及其进度视图。
 *
 * <p>{@code totalCount} 是建批时的估算行数，只用于进度展示。
 * {@code status} 取值为 {@code WAITING}、{@code RUNNING}、{@code PAUSED}、{@code DONE}、{@code FAILED}。</p>
 *
 * @author yuan686
 */
@Data
@Schema(description = "重发批次进度")
public class RepublishBatchView {

    /** 批次主键。 */
    private Long batchId;
    /** 数据域。 */
    private String domain;
    /** {@code MANUAL} 或 {@code SCHEDULED}。 */
    private String triggerType;
    /** 建批时的范围限定；为空表示该租户全部范围。 */
    private List<Long> scopeIds;
    /** 是否仅在夜间窗口执行。 */
    private Boolean nightOnly;
    /** 批次状态名。 */
    private String status;
    /** 建批时估算的行数，非实时精确值。 */
    private Long totalCount;
    /** 已写入 outbox 的行数。 */
    private Long writtenCount;
    /** 最近一次失败原因摘要。 */
    private String lastError;
    /** 开始执行时间。 */
    private LocalDateTime startedTime;
    /** 进入终态的时间。 */
    private LocalDateTime finishedTime;
    /** 建批时间。 */
    private LocalDateTime createdTime;
}
