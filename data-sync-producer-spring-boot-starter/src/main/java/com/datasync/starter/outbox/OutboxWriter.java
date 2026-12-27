package com.datasync.starter.outbox;

import com.datasync.common.ChangeSource;
import com.datasync.common.Operation;
import com.datasync.common.PayloadMode;
import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.entity.OutboxEntry;
import com.datasync.starter.mapper.AggregateVersionMapper;
import com.datasync.starter.republish.RealtimeOverrideTracker;
import com.datasync.starter.support.BusinessException;
import com.datasync.starter.support.SnowflakeIdGenerator;
import org.slf4j.MDC;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 事务内写 outbox 的唯一入口：按主键升序锁版本行，版本 +1，再 INSERT。
 *
 * <p>写入必须处于业务事务中；不在事务中直接拒绝。批量插入分批不超过 1000。
 * PAYLOAD 快照必须在持有版本锁之后取得。ID 模式写入 {@code payload_json={}}。</p>
 *
 * <p>内部实现，不属于接入方稳定 API。</p>
 *
 * @author yuan686
 */
public class OutboxWriter {

    private static final int INSERT_CHUNK = 1000;
    static final int VERSION_CHUNK = 500;

    private final SnowflakeIdGenerator ids;
    private final AggregateVersionMapper versionMapper;
    private final OutboxStore outboxStore;
    private final ObjectProvider<RealtimeOverrideTracker> overrides;
    private final String producer;
    private final int shardCount;
    private final SyncProperties properties;

    public OutboxWriter(SnowflakeIdGenerator ids, AggregateVersionMapper versionMapper, OutboxStore outboxStore,
                        ObjectProvider<RealtimeOverrideTracker> overrides, String producer, int shardCount) {
        this(ids, versionMapper, outboxStore, overrides, producer, shardCount, null);
    }

    public OutboxWriter(SnowflakeIdGenerator ids, AggregateVersionMapper versionMapper, OutboxStore outboxStore,
                        ObjectProvider<RealtimeOverrideTracker> overrides, String producer, int shardCount,
                        SyncProperties properties) {
        this.ids = ids;
        this.versionMapper = versionMapper;
        this.outboxStore = outboxStore;
        this.overrides = overrides;
        this.producer = producer;
        this.shardCount = shardCount;
        this.properties = properties;
    }

    /** 按主键升序占位并锁版本行。须在读快照之前调用。 */
    public void lockVersions(String domain, java.util.Collection<Long> aggregateIds) {
        requireTransaction();
        versionMapper.lockVersions(domain, aggregateIds, ids::nextId, VERSION_CHUNK);
    }

    @Transactional(rollbackFor = Exception.class)
    public int write(String domain, Long tenantId, Map<Long, String> payloads, com.datasync.common.Operation op,
                     ChangeSource source, String traceId) {
        Map<Long, OutboxWrite> items = new java.util.LinkedHashMap<>();
        payloads.forEach((id, json) -> items.put(id, new OutboxWrite(op, json)));
        return write(domain, tenantId, items, source, traceId);
    }

    @Transactional(rollbackFor = Exception.class)
    public int write(String domain, Long tenantId, Map<Long, OutboxWrite> items, ChangeSource source, String traceId) {
        return writeRows(domain, tenantId, items, source, traceId).size();
    }

    /**
     * 登记一条独立业务事件，不与同事务其它事件合并，便于一次业务动作发布多条事件。
     * 调用方负责载荷编码与 PAYLOAD 模式校验。
     *
     * @return 事务内生成的稳定事件 ID，即 outbox 主键
     */
    public String appendEvent(String domain, Long tenantId, Long eventKey, String payloadJson) {
        String trace = MDC.get("traceId");
        List<OutboxEntry> rows = writeRows(domain, tenantId,
                Map.of(eventKey, new OutboxWrite(Operation.UPDATE, payloadJson)), ChangeSource.CHANGE,
                trace == null || trace.isBlank() ? null : trace);
        return rows.get(0).getEventId();
    }

    private List<OutboxEntry> writeRows(String domain, Long tenantId, Map<Long, OutboxWrite> items,
                                        ChangeSource source, String traceId) {
        requireTransaction();
        PayloadMode mode = properties == null ? PayloadMode.PAYLOAD : properties.payloadMode(domain);
        validatePayloadSize(domain, items, mode);
        Map<Long, Long> versions = versionMapper.incrementAndGetBatch(domain, items.keySet(), ids::nextId, VERSION_CHUNK);
        List<OutboxEntry> rows = new ArrayList<>(items.size());
        items.forEach((aggregateId, item) -> {
            long eventId = ids.nextId();
            OutboxEntry row = new OutboxEntry();
            row.setId(eventId);
            row.setEventId(String.valueOf(eventId));
            row.setTenantId(tenantId);
            row.setDomain(domain);
            row.setAggregateId(aggregateId);
            row.setAggregateVersion(versions.get(aggregateId));
            row.setShard(Math.floorMod(aggregateId, shardCount));
            row.setOp(item.op().name());
            row.setSource(source.name());
            row.setPayloadJson(mode.idMode() ? "{}" : item.payloadJson());
            row.setSchemaVersion(mode.schemaVersion());
            row.setTraceId(traceId);
            row.setProducer(producer);
            rows.add(row);
        });
        for (int from = 0; from < rows.size(); from += INSERT_CHUNK) {
            outboxStore.insert(rows.subList(from, Math.min(from + INSERT_CHUNK, rows.size())));
        }
        if (source == ChangeSource.CHANGE && overrides != null) {
            RealtimeOverrideTracker tracker = overrides.getIfAvailable();
            if (tracker != null) {
                Set<Long> ids = Set.copyOf(items.keySet());
                // 只在事务提交成功后标记实时覆盖，回滚时不得让回填误跳过这些聚合。
                if (TransactionSynchronizationManager.isSynchronizationActive()) {
                    TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                        @Override
                        public void afterCommit() {
                            tracker.mark(domain, ids);
                        }
                    });
                } else {
                    tracker.mark(domain, ids);
                }
            }
        }
        return rows;
    }

    /**
     * 在推进聚合版本前拒绝超限载荷。回填与实时写入共用该检查，避免超限行先入库再被 relay 转入死信。
     */
    private void validatePayloadSize(String domain, Map<Long, OutboxWrite> items, PayloadMode mode) {
        if (properties == null || mode.idMode() || items.isEmpty()) {
            return;
        }
        int limit = properties.maxMessageBytes(domain);
        for (OutboxWrite item : items.values()) {
            int bytes = item.payloadJson() == null ? 0 : item.payloadJson().getBytes(StandardCharsets.UTF_8).length;
            if (bytes > limit) {
                throw new BusinessException("写入 outbox 失败：域 " + domain + " 的快照 " + bytes
                        + " 字节，超过消息上限 " + limit + " 字节");
            }
        }
    }

    private static void requireTransaction() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("写 outbox 必须处于真实事务内，请先开启业务事务");
        }
    }
}
