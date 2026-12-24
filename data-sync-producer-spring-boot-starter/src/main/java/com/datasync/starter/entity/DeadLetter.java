package com.datasync.starter.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableField;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.Data;

import java.time.LocalDateTime;

/**
 * {@code bus_dead_letter} 行：不可重试或重试超限事件，保留原 {@code event_id} 与当时的 payload 供重放。
 *
 * <p>{@code replayStatus=0} 表示待重放。{@code schemaVersion} 是进入死信时的 outbox 模式版本：
 * PAYLOAD 为 2；ID 模式行保持 3。回查只改内存中的 {@code payloadJson}，不改 outbox 的模式版本。
 * 因此 ID 模式回查失败时 {@code payloadJson} 可能仍为 {@code {}}，回查成功后的发送失败则为完整快照。
 * 重放后由 relay 再次按模式版本决定是否回查。{@code listPending} 会返回 payload，接入方展示或打日志时不要输出敏感字段原文。</p>
 *
 * @author yuan686
 */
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
    @TableField("created_time")
    private LocalDateTime createdTime;
    @TableField("updated_time")
    private LocalDateTime updatedTime;
}
