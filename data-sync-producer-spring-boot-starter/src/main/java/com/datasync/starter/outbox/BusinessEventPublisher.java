package com.datasync.starter.outbox;

import com.datasync.common.domain.DomainKey;
import com.datasync.common.envelope.EnvelopeCodec;
import com.datasync.common.envelope.PayloadMode;
import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.support.BusinessException;
import com.datasync.starter.support.BusinessValidations;
import com.datasync.starter.support.Transactions;

import java.util.Map;

/**
 * 通用业务事件发布入口，不要求存在聚合快照或 {@code DataDomain}。
 *
 * <p>每条事件独立写入 outbox，不按聚合合并。建议使用专门配置的事件域，不要把事件载荷混入
 * 绑定镜像表的数据同步域：信封仍沿用聚合变更格式，{@code aggregateId} 为事件分区键，
 * {@code aggregateVersion} 按该键递增，{@code op} 固定为 {@code UPDATE}。</p>
 *
 * <p>必须处于真实 Spring 事务内，与业务写入共用事务和数据源。事件按分区键进入同一 Kafka 分区，
 * 但并发事务的调用先后不等于提交先后，业务需要严格定序时应携带自己的业务序号。</p>
 *
 * @author yuan686
 */
public final class BusinessEventPublisher {

    private final OutboxWriter writer;
    private final SyncProperties properties;

    public BusinessEventPublisher(OutboxWriter writer, SyncProperties properties) {
        this.writer = writer;
        this.properties = properties;
    }

    /** 总线关闭时供自动配置提供的无副作用实例。 */
    public static BusinessEventPublisher disabled() {
        return new BusinessEventPublisher(null, null);
    }

    /**
     * 在当前业务事务内发布一条独立业务事件。未配置该域时不写入并返回 {@code null}，
     * 与其它发布入口在总线未启用时的行为一致。
     *
     * @param domain   已配置的事件域，同时决定 Kafka topic
     * @param tenantId 租户 ID
     * @param eventKey 事件分区键，映射为信封 {@code aggregateId}；同一键的事件进入同一分区
     * @param event    业务事件内容，必须能序列化为 JSON 对象，由接入方定义稳定字段契约
     * @return 稳定事件 ID；未配置该域时为 {@code null}
     * @throws BusinessException        参数为空、载荷无法序列化为对象或超过域上限
     * @throws IllegalStateException    当前线程没有真实事务，或该域配置为 ID 模式
     */
    public String publish(DomainKey<?> domain, Long tenantId, Long eventKey, Object event) {
        if (writer == null) {
            return null;
        }
        BusinessValidations.requireNotNull(domain, "事件域不能为空");
        if (!properties.configuredDomains().contains(domain.name())) {
            return null;
        }
        if (properties.payloadMode(domain.name()) != PayloadMode.PAYLOAD) {
            throw new IllegalStateException("业务事件域 " + domain.name() + " 必须使用 PAYLOAD 模式，不能依赖快照回查");
        }
        BusinessValidations.requireNotNull(tenantId, "业务事件的租户 ID 和分区键不能为空");
        BusinessValidations.requireNotNull(eventKey, "业务事件的租户 ID 和分区键不能为空");
        BusinessValidations.requireNotNull(event, "业务事件内容不能为空");
        Transactions.requireActive();
        String json = EnvelopeCodec.writePayload(event);
        try {
            EnvelopeCodec.readPayload(json, Map.class);
        } catch (IllegalArgumentException e) {
            throw new BusinessException("业务事件内容必须是 JSON 对象，不能是数组或标量");
        }
        return writer.appendEvent(domain.name(), tenantId, eventKey, json);
    }
}
