package com.datasync.common;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.OffsetDateTime;

/**
 * 跨服务传输的消息信封（线协议 v2）。
 *
 * <p>这是生产端与消费端唯一的稳定契约。字段名与 JSON 线协议保持一致，
 * 任何字段的增删都必须升级 {@link #SCHEMA_VERSION}，并保证新旧消费者可兼容。</p>
 *
 * <p>v2 相对 v1：删除 {@code seq}/{@code rowHash}，新增 {@code aggregateVersion}/{@code traceId}；
 * payload 是完整快照。PAYLOAD 模式在事务内读取；ID 模式在事务提交后、投递前由生产端回查。
 * 读取 v1 消息时容忍旧字段存在但忽略
 * （{@link EnvelopeCodec} 关闭了未知属性失败），存量 v1 消息按消费完处理。</p>
 *
 * <p>Kafka topic 为 {@code bus.v1.{domain}}，消息 key 为 {@link #aggregateId}。</p>
 *
 * @param <P> 数据域的整行内容快照
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Schema(description = "主数据下发消息信封 v2")
public class MessageEnvelope<P> {

    /** PAYLOAD 模式线协议版本。v1=1；v2=2。 */
    public static final int SCHEMA_VERSION = 2;

    /** ID 模式线协议版本。 */
    public static final int SCHEMA_VERSION_ID = 3;

    @Schema(description = "事件稳定身份，取事务内生成的 outbox 主键；重发/死信重放保持不变")
    private String eventId;

    @Schema(description = "数据域，例如 property、project")
    private String domain;

    @Schema(description = "线协议版本，v2=2")
    private Integer schemaVersion;

    @Schema(description = "租户 ID")
    private Long tenantId;

    @Schema(description = "聚合主键字符串，同时作为 Kafka 消息 key")
    private String aggregateId;

    @Schema(description = "该聚合的事务内递增版本；同聚合有序与消费端乱序检测")
    private long aggregateVersion;

    @Schema(description = "操作类型")
    private Operation op;

    @Schema(description = "消息来源")
    private ChangeSource source;

    @Schema(description = "事件写入时间，近似业务事务提交时间")
    private OffsetDateTime occurredAt;

    @Schema(description = "从业务线程 MDC 捕获，relay 不得重新取值")
    private String traceId;

    @Schema(description = "生产者服务名")
    private String producer;

    @Schema(description = "完整业务快照。PAYLOAD 在事务内读取；ID 在提交后由生产端回查。DELETE 为空对象")
    private P payload;

    /**
     * @return 数值形式的主键，空值时返回 null
     */
    public Long aggregateIdValue() {
        return aggregateId == null ? null : Long.valueOf(aggregateId);
    }
}
