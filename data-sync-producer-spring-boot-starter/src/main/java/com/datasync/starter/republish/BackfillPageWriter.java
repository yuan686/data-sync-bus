package com.datasync.starter.republish;

import com.datasync.common.ChangeSource;
import com.datasync.common.EnvelopeCodec;
import com.datasync.common.Operation;
import com.datasync.common.PayloadMode;
import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.entity.RepublishBatch;
import com.datasync.starter.outbox.OutboxWrite;
import com.datasync.starter.outbox.OutboxWriter;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 回填单页写入：同一事务内锁版本、写 outbox（source=REPUBLISH, op=SNAPSHOT）并推进游标。
 * PAYLOAD 再读快照；ID 只登记主键，完整快照由 relay 在投递前回查。正确性靠版本行锁；{@link RealtimeOverrideTracker} 只做本进程减载。
 */
public class BackfillPageWriter {

    /** 单事务内跳过空租户/空范围的上限，避免无界循环（TXN-004）。 */
    static final int MAX_EMPTY_STEPS = 1000;
    /** 回查快照的 IN 上限（PERF-005）。 */
    private static final int SNAPSHOT_CHUNK = 500;

    private final OutboxWriter outboxWriter;
    private final RepublishMapper batchMapper;
    private final RealtimeOverrideTracker overrides;
    private final String domain;
    private final PayloadMode payloadMode;
    private final TransactionTemplate tx;
    private final ZoneId zone;

    public BackfillPageWriter(OutboxWriter outboxWriter, RepublishMapper batchMapper,
                              RealtimeOverrideTracker overrides, SyncProperties properties) {
        this(outboxWriter, batchMapper, overrides, properties, null);
    }

    public BackfillPageWriter(OutboxWriter outboxWriter, RepublishMapper batchMapper,
                              RealtimeOverrideTracker overrides, SyncProperties properties, TransactionTemplate tx) {
        this.outboxWriter = outboxWriter;
        this.batchMapper = batchMapper;
        this.overrides = overrides;
        this.domain = properties.getDomain();
        this.payloadMode = properties.payloadMode(properties.getDomain());
        this.tx = tx;
        this.zone = ZoneId.of(properties.getRepublish().getZone());
    }

    /** @param finished 批次已遍历完成 @param written 本页写出行数（被实时覆盖的聚合不计） */
    public record PageResult(int written, boolean finished) {
    }

    /** outbox 写入与游标推进同事务（TXN-002）；非 Bean 场景用显式 TransactionTemplate。 */
    public PageResult writePage(RepublishBatch batch, DataDomain<?> dataDomain, int limit, List<Long> scope) {
        if (tx == null) {
            return doWritePage(batch, dataDomain, limit, scope);
        }
        PageResult[] result = new PageResult[1];
        tx.executeWithoutResult(status -> result[0] = doWritePage(batch, dataDomain, limit, scope));
        return result[0];
    }

    private PageResult doWritePage(RepublishBatch batch, DataDomain<?> dataDomain, int limit, List<Long> scope) {
        boolean manual = RepublishBatch.TRIGGER_MANUAL.equals(batch.getTriggerType());
        Long tenantId = batch.getCursorTenantId() == null
                ? (manual ? batch.getTenantId() : dataDomain.nextTenant(null)) : batch.getCursorTenantId();
        Long scopeId = batch.getCursorScopeId();
        Long afterId = batch.getCursorAggregateId();
        int emptySteps = 0;
        while (tenantId != null) {
            if (scopeId == null) {
                scopeId = dataDomain.nextScope(tenantId, null, scope);
                afterId = null;
            }
            while (scopeId != null) {
                List<Long> page = dataDomain.pageIds(tenantId, scopeId, afterId, limit);
                if (!page.isEmpty()) {
                    int written = writeSnapshot(batch, dataDomain, tenantId, page);
                    batchMapper.advance(batch.getId(), tenantId, scopeId, page.get(page.size() - 1), written,
                            LocalDateTime.now(), LocalDateTime.now());
                    return new PageResult(written, false);
                }
                Long nextScope = dataDomain.nextScope(tenantId, scopeId, scope);
                afterId = null;
                if (++emptySteps >= MAX_EMPTY_STEPS) {
                    if (manual) {
                        batchMapper.markStatus(batch.getId(), BatchStatus.PAUSED.code(), LocalDateTime.now());
                        return new PageResult(0, false);
                    }
                    Long nextTenant = dataDomain.nextTenant(tenantId);
                    batchMapper.advance(batch.getId(), nextTenant, null, null, 0,
                            LocalDateTime.now(), LocalDateTime.now());
                    return new PageResult(0, false);
                }
                scopeId = nextScope;
            }
            if (manual) {
                break;
            }
            tenantId = dataDomain.nextTenant(tenantId);
            if (tenantId != null && ++emptySteps >= MAX_EMPTY_STEPS) {
                batchMapper.advance(batch.getId(), tenantId, null, null, 0,
                        LocalDateTime.now(), LocalDateTime.now());
                return new PageResult(0, false);
            }
        }
        batchMapper.markStatus(batch.getId(), BatchStatus.DONE.code(), LocalDateTime.now());
        return new PageResult(0, true);
    }

    private int writeSnapshot(RepublishBatch batch, DataDomain<?> dataDomain, Long tenantId, List<Long> page) {
        Set<Long> skip = batch.getWatermarkStart() == null ? Set.of()
                : overrides.overridesSince(domain, batch.getWatermarkStart().atZone(zone)
                        .toInstant().toEpochMilli());
        List<Long> candidates = page.stream().filter(id -> !skip.contains(id)).distinct().sorted().toList();
        if (candidates.isEmpty()) {
            return 0;
        }
        if (!TransactionSynchronizationManager.isActualTransactionActive() && tx == null) {
            throw new IllegalStateException("写 outbox 必须处于真实事务内，请先开启业务事务");
        }
        outboxWriter.lockVersions(domain, candidates);
        Map<Long, OutboxWrite> items = new LinkedHashMap<>();
        if (payloadMode.idMode()) {
            for (Long aggregateId : candidates) {
                items.put(aggregateId, new OutboxWrite(Operation.SNAPSHOT, "{}"));
            }
        } else {
            Map<Long, ?> current = loadSnapshots(dataDomain, candidates);
            for (Long aggregateId : candidates) {
                Object snapshot = current.get(aggregateId);
                if (snapshot == null) {
                    continue;
                }
                items.put(aggregateId, new OutboxWrite(Operation.SNAPSHOT, EnvelopeCodec.writePayload(snapshot)));
            }
        }
        if (items.isEmpty()) {
            return 0;
        }
        return outboxWriter.write(domain, tenantId, items, ChangeSource.REPUBLISH, null);
    }

    private static Map<Long, ?> loadSnapshots(DataDomain<?> dataDomain, List<Long> ids) {
        Map<Long, Object> loaded = new LinkedHashMap<>();
        for (int from = 0; from < ids.size(); from += SNAPSHOT_CHUNK) {
            List<Long> chunk = ids.subList(from, Math.min(from + SNAPSHOT_CHUNK, ids.size()));
            loaded.putAll(dataDomain.loadSnapshot(chunk));
        }
        return loaded;
    }
}
