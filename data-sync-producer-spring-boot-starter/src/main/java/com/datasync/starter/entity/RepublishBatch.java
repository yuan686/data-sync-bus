package com.datasync.starter.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import com.datasync.starter.republish.BatchStatus;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * bus_republish_batch：分块增量回填批次与三级游标。
 * 游标推进与 outbox 写入同事务，进程重启后从游标续跑。
 */
@Data
@TableName("bus_republish_batch")
public class RepublishBatch {

    public static final String TRIGGER_SCHEDULED = "SCHEDULED";
    public static final String TRIGGER_MANUAL = "MANUAL";

    @TableId(value = "id", type = IdType.INPUT)
    private Long id;
    @TableField("domain")
    private String domain;
    @TableField("trigger_type")
    private String triggerType;
    @TableField("tenant_id")
    private Long tenantId;
    @TableField("scope_json")
    private String scopeIds;
    @TableField("snapshot_id")
    private String snapshotId;
    @TableField("night_only")
    private Integer nightOnly;
    /** TINYINT：0=WAITING 1=RUNNING 2=PAUSED 3=DONE 4=FAILED。 */
    @TableField("status")
    private Integer status;
    @TableField("watermark_start")
    private LocalDateTime watermarkStart;
    @TableField("cursor_tenant_id")
    private Long cursorTenantId;
    @TableField("cursor_scope_id")
    private Long cursorScopeId;
    @TableField("cursor_aggregate_id")
    private Long cursorAggregateId;
    @TableField("total_count")
    private Long totalCount;
    @TableField("written_count")
    private Long writtenCount;
    @TableField("fail_count")
    private Integer failCount;
    @TableField("last_error")
    private String lastError;
    @TableField("started_time")
    private LocalDateTime startedTime;
    @TableField("finished_time")
    private LocalDateTime finishedTime;
    @TableField("is_deleted")
    private Integer isDeleted;
    @TableField("created_by")
    private Long createdBy;
    @TableField("created_time")
    private LocalDateTime createdTime;
    @TableField("updated_by")
    private Long updatedBy;
    @TableField("updated_time")
    private LocalDateTime updatedTime;

    public BatchStatus status() {
        return status == null ? null : BatchStatus.of(status);
    }
}
