package com.datasync.starter.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.envelope.Operation;
import com.datasync.starter.outbox.OutboxStatus;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * {@code bus_outbox} 行：事务内登记的事件与 relay 领取、重试、死信状态。
 *
 * <p>PAYLOAD 模式 {@code payloadJson} 为完整快照，{@code schemaVersion=2}。
 * ID 模式事务内 {@code payloadJson={}}、{@code schemaVersion=3}，relay 投递前回查完整快照。
 * 非数据库列 {@code envelope}/{@code encodedValue} 只在本轮发送期间使用。</p>
 *
 * @author yuan686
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
    /** outbox 模式版本：PAYLOAD=2；ID=3 表示待回查。Kafka 信封固定为 2。 */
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
    @TableField("created_time")
    private LocalDateTime createdTime;
    @TableField("updated_time")
    private LocalDateTime updatedTime;

    /** 本轮投递的信封与编码结果，非数据库列；避免在发送阶段重复装配与序列化。 */
    @TableField(exist = false)
    private MessageEnvelope<Object> envelope;
    @TableField(exist = false)
    private String encodedValue;

    /** @return 操作类型；{@code op} 为空时返回 {@code null} */
    public Operation operation() {
        return Operation.of(op);
    }

    /** @return 消息来源；{@code source} 为空时返回 {@code null} */
    public ChangeSource changeSource() {
        return ChangeSource.of(source);
    }

    /** @return 投递状态；{@code status} 为空时返回 {@code null} */
    public OutboxStatus status() {
        return status == null ? null : OutboxStatus.of(status);
    }
}
