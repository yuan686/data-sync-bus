package com.datasync.starter.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/** bus_dead_letter：不可重试/重试超限事件，保留原 event_id 与完整快照供重放。 */
@Data
@TableName("bus_dead_letter")
public class DeadLetter {

    @TableId(value = "id", type = IdType.INPUT)
    private Long id;
    @TableField("event_id")
    private String eventId;
    @TableField("domain")
    private String domain;
    @TableField("tenant_id")
    private Long tenantId;
    @TableField("aggregate_id")
    private Long aggregateId;
    @TableField("aggregate_version")
    private Long aggregateVersion;
    @TableField("op")
    private String op;
    @TableField("source")
    private String source;
    @TableField("payload_json")
    private String payloadJson;
    @TableField("schema_version")
    private Integer schemaVersion;
    @TableField("trace_id")
    private String traceId;
    @TableField("shard")
    private Integer shard;
    @TableField("attempts")
    private Integer attempts;
    @TableField("fail_reason")
    private String failReason;
    @TableField("replay_status")
    private Integer replayStatus;
    @TableField("replayed_time")
    private LocalDateTime replayedTime;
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
}
