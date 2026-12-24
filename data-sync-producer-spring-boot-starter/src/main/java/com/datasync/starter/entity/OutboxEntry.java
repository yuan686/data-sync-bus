package com.datasync.starter.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import com.datasync.common.ChangeSource;
import com.datasync.common.MessageEnvelope;
import com.datasync.common.Operation;
import com.datasync.starter.outbox.OutboxStatus;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * bus_outbox：事务内完整事件快照 + relay 领取/重试/死信状态。
 */
@Data
@TableName("bus_outbox")
public class OutboxEntry {

    @TableId(value = "id", type = IdType.INPUT)
    private Long id;
    @TableField("event_id")
    private String eventId;
    @TableField("tenant_id")
    private Long tenantId;
    @TableField("domain")
    private String domain;
    @TableField("aggregate_id")
    private Long aggregateId;
    @TableField("aggregate_version")
    private Long aggregateVersion;
    @TableField("shard")
    private Integer shard;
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
    @TableField("producer")
    private String producer;

    @TableField("status")
    private Integer status;
    @TableField("attempts")
    private Integer attempts;
    @TableField("next_attempt_at")
    private LocalDateTime nextAttemptAt;
    @TableField("claim_token")
    private String claimToken;
    @TableField("lease_until")
    private LocalDateTime leaseUntil;
    @TableField("sent_time")
    private LocalDateTime sentTime;
    @TableField("last_error")
    private String lastError;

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

    /** 本轮投递的信封与编码结果，非数据库列；避免在发送阶段重复装配与序列化。 */
    @TableField(exist = false)
    private MessageEnvelope<Object> envelope;
    @TableField(exist = false)
    private String encodedValue;

    public Operation operation() {
        return Operation.of(op);
    }

    public ChangeSource changeSource() {
        return ChangeSource.of(source);
    }

    public OutboxStatus status() {
        return status == null ? null : OutboxStatus.of(status);
    }
}
