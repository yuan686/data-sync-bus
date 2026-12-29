package com.datasync.starter.outbox;

import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.envelope.Operation;
import com.datasync.common.envelope.PayloadMode;
import com.datasync.common.support.Batches;
import com.datasync.common.support.BusConstants;
import com.datasync.common.support.Texts;
import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.entity.OutboxEntry;
import com.datasync.starter.republish.RealtimeOverrideTracker;
import com.datasync.starter.support.BusinessException;
import com.datasync.starter.support.SnowflakeIdGenerator;
import com.datasync.starter.support.TraceContext;
import com.datasync.starter.support.Transactions;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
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

    private static final int INSERT_CHUNK = BusConstants.MAX_BATCH_SIZE;
    static final int VERSION_CHUNK = BusConstants.CHUNK_SIZE;

    private final SnowflakeIdGenerator ids;
    private final AggregateVersionLocker versionLocker;
    private final OutboxStore outboxStore;
    private final ObjectProvider<RealtimeOverrideTracker> overrides;
    private final String producer;
    private final int shardCount;
    private final SyncProperties properties;

    public OutboxWriter(SnowflakeIdGenerator ids, AggregateVersionLocker versionLocker, OutboxStore outboxStore,
                        ObjectProvider<RealtimeOverrideTracker> overrides, String producer, int shardCount) {
        this(ids, versionLocker, outboxStore, overrides, producer, shardCount, null);
    }

    public OutboxWriter(SnowflakeIdGenerator ids, AggregateVersionLocker versionLocker, OutboxStore outboxStore,
                        ObjectProvider<RealtimeOverrideTracker> overrides, String producer, int shardCount,
                        SyncProperties properties) {
        this.ids = ids;
        this.versionLocker = versionLocker;
        this.outboxStore = outboxStore;
        this.overrides = overrides;
        this.producer = producer;
        this.shardCount = shardCount;
        this.properties = properties;
    }

    /** 按主键升序占位并锁版本行。须在读快照之前调用。 */
    public void lockVersions(String domain, Collection<Long> aggregateIds) {
        Transactions.requireTransactionActive();
        versionLocker.lockVersions(domain, aggregateIds, ids::nextId, VERSION_CHUNK);
    }

    /**
     * 在真实事务中递增聚合版本并按操作写入 outbox
     * @param domain 数据域名称
     * @param payloads 主键到快照 JSON 的映射
     * @param op 变更操作类型
     * @param source 变更来源
     * @param traceId 链路追踪标识
     */
    @Transactional(rollbackFor = Exception.class)
    public int write(String domain, Long tenantId, Map<Long, String> payloads, Operation op,
                     ChangeSource source, String traceId) {
        Map<Long, OutboxWrite> items = new LinkedHashMap<>();
        payloads.forEach((id, json) -> items.put(id, new OutboxWrite(op, json)));
        return write(domain, tenantId, items, source, traceId);
    }

    /**
     * 在真实事务中递增聚合版本并按操作写入 outbox
     * @param domain 数据域名称
     * @param items 待处理条目
     * @param source 变更来源
     * @param traceId 链路追踪标识
     * @return 本次写入 outbox 的行数
     */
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
        List<OutboxEntry> rows = writeRows(domain, tenantId,
                Map.of(eventKey, new OutboxWrite(Operation.UPDATE, payloadJson)), ChangeSource.CHANGE,
                TraceContext.traceId());
        return rows.get(0).getEventId();
    }

    private List<OutboxEntry> writeRows(String domain, Long tenantId, Map<Long, OutboxWrite> items,
                                        ChangeSource source, String traceId) {
        Transactions.requireTransactionActive();
        PayloadMode mode = properties == null ? PayloadMode.PAYLOAD : properties.payloadMode(domain);
        validatePayloadSize(domain, items, mode);
        Map<Long, Long> versions = versionLocker.incrementAndGetBatch(domain, items.keySet(), ids::nextId, VERSION_CHUNK);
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
            row.setPayloadJson(mode.idMode() ? BusConstants.EMPTY_OBJECT_JSON : item.payloadJson());
            row.setSchemaVersion(mode.schemaVersion());
            row.setTraceId(traceId);
            row.setProducer(producer);
            rows.add(row);
        });
        Batches.forEachChunk(rows, INSERT_CHUNK, outboxStore::insert);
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
            int bytes = item.payloadJson() == null ? 0 : Texts.utf8Length(item.payloadJson());
            if (bytes > limit) {
                throw new BusinessException("写入 outbox 失败：域 " + domain + " 的快照 " + bytes
                        + " 字节，超过消息上限 " + limit + " 字节");
            }
        }
    }
}
