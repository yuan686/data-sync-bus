package com.datasync.starter.outbox;

import com.datasync.common.ChangeSource;
import com.datasync.common.PayloadMode;
import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.entity.OutboxEntry;
import com.datasync.starter.mapper.AggregateVersionMapper;
import com.datasync.starter.republish.RealtimeOverrideTracker;
import com.datasync.starter.support.SnowflakeIdGenerator;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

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
        requireTransaction();
        PayloadMode mode = properties == null ? PayloadMode.PAYLOAD : properties.payloadMode(domain);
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
        return rows.size();
    }

    private static void requireTransaction() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("写 outbox 必须处于真实事务内，请先开启业务事务");
        }
    }
}
