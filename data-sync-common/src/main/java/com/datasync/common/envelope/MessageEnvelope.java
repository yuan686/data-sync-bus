package com.datasync.common.envelope;

import io.swagger.v3.oas.annotations.media.Schema;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.OffsetDateTime;

/**
 * 跨服务传输的消息信封（线协议 v2）。
 *
 * <p>这是生产端与消费端唯一的稳定契约。字段名与 JSON 线协议保持一致。
 * 新增字段只能追加，消费端忽略未知字段；不兼容变更必须升级 {@link #SCHEMA_VERSION}，
 * 并先升级消费端再升级生产端。</p>
 *
 * <p>v2 相对 v1：删除 {@code seq}/{@code rowHash}，新增 {@code aggregateVersion}/{@code traceId}。
 * {@code payload} 是完整业务快照。PAYLOAD 模式在业务事务内读取；ID 模式在事务提交后、
 * 投递 Kafka 前由生产端回查。两种模式投递到 Kafka 的信封都使用 {@link #SCHEMA_VERSION}。
 * {@link #SCHEMA_VERSION_ID} 只标记 outbox 行仍待回查，不会出现在 Kafka 消息里。
 * 读取 v1 消息时容忍旧字段存在但忽略（{@link EnvelopeCodec} 关闭了未知属性失败），
 * 存量 v1 消息按消费完处理。</p>
 *
 * <p>同一信封同时服务于数据同步与消息通知。Kafka topic 默认为 {@code bus.v1.{domain}}，
 * 消息 key 为 {@link #aggregateId}。数据同步路径下，消费端按镜像表 {@code aggregate_version}
 * 条件写入实现幂等，不按 {@link #eventId} 去重；消息通知路径下，消费端在自定义
 * {@code ChangeHandler} 中自行判断并保证发送幂等（如使用 {@link #eventId}，或
 * 域 + 聚合主键 + 版本作为幂等键）。</p>
 *
 * @param <P> 数据域的整行内容快照
 *
 * @author yuan686
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@Schema(description = "数据同步与消息通知共用的业务变更消息信封 v2")
public class MessageEnvelope<P> {

    /** Kafka 信封线协议版本。PAYLOAD 与 ID 模式投递到 Kafka 时都使用该值。 */
    public static final int SCHEMA_VERSION = 2;

    /**
     * outbox 行标记：ID 模式事务内只写入主键占位，提交后由 relay 回查完整快照。
     * 该值只存在于生产端 outbox / 死信，Kafka 信封仍为 {@link #SCHEMA_VERSION}。
     */
    public static final int SCHEMA_VERSION_ID = 3;

    /**
     * 事件稳定身份，取事务内生成的 outbox 主键；死信重放保留原值，全量回填每次生成新值。
     * 镜像写入不按本字段去重；通知发送可将其作为幂等键，但应过滤全量回填。
     */
    @Schema(description = "事件稳定身份，取事务内生成的 outbox 主键；死信重放保留原值，全量回填每次新生成")
    private String eventId;

    /** 数据域，例如 property、project。 */
    @Schema(description = "数据域，例如 property、project")
    private String domain;

    /** Kafka 信封线协议版本，当前固定为 {@link #SCHEMA_VERSION}。 */
    @Schema(description = "Kafka 信封线协议版本，当前固定为 2")
    private Integer schemaVersion;

    /** 租户 ID。 */
    @Schema(description = "租户 ID")
    private Long tenantId;

    /** 聚合主键字符串，同时作为 Kafka 消息 key。 */
    @Schema(description = "聚合主键字符串，同时作为 Kafka 消息 key")
    private String aggregateId;

    /** 该聚合的事务内递增版本。消费端按此做幂等与乱序检测。 */
    @Schema(description = "该聚合的事务内递增版本；同聚合有序与消费端乱序检测")
    private long aggregateVersion;

    /** 操作类型。 */
    @Schema(description = "操作类型")
    private Operation op;

    /** 消息来源。两种来源写入逻辑相同，仅用于监控与排查。 */
    @Schema(description = "消息来源")
    private ChangeSource source;

    /** 事件写入时间，近似业务事务提交时间。 */
    @Schema(description = "事件写入时间，近似业务事务提交时间")
    private OffsetDateTime occurredAt;

    /** 从业务线程 MDC 捕获，relay 不得重新取值。 */
    @Schema(description = "从业务线程 MDC 捕获，relay 不得重新取值")
    private String traceId;

    /** 生产者服务名。 */
    @Schema(description = "生产者服务名")
    private String producer;

    /** 完整业务快照。PAYLOAD 在事务内读取；ID 在提交后由生产端回查。DELETE 为空对象。 */
    @Schema(description = "完整业务快照。PAYLOAD 在事务内读取；ID 在提交后由生产端回查。DELETE 为空对象")
    private P payload;

    /**
     * 把 {@link #aggregateId} 解析为数值主键。
     *
     * @return 数值形式的主键；{@code aggregateId} 为空时返回 {@code null}
     * @throws NumberFormatException {@code aggregateId} 不是合法长整型
     */
    public Long aggregateIdValue() {
        return aggregateId == null ? null : Long.valueOf(aggregateId);
    }
}
