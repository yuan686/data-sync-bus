package com.datasync.starter.republish;

import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.envelope.EnvelopeCodec;
import com.datasync.common.envelope.Operation;
import com.datasync.common.envelope.PayloadMode;
import com.datasync.common.support.Batches;
import com.datasync.common.support.BusConstants;
import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.domain.DomainSnapshots;
import com.datasync.starter.entity.RepublishBatch;
import com.datasync.starter.outbox.OutboxWrite;
import com.datasync.starter.outbox.OutboxWriter;
import com.datasync.starter.support.Transactions;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 回填单页写入：同一事务内锁版本、写 outbox（source=REPUBLISH, op=SNAPSHOT）并推进游标。
 * PAYLOAD 再读快照；ID 只登记主键，完整快照由 relay 在投递前回查。正确性靠版本行锁；{@link RealtimeOverrideTracker} 只做本进程减载。
 *
 * @author yuan686
 */
public class BackfillPageWriter {

    /** 单事务内跳过空租户/空范围的上限，避免无界循环；达到后落游标并暂停，下个 tick 从当前范围继续。 */
    static final int MAX_EMPTY_STEPS = 1000;

    private final OutboxWriter outboxWriter;
    private final RepublishMapper batchMapper;
    private final RealtimeOverrideTracker overrides;
    private final String domain;
    private final PayloadMode payloadMode;
    private final TransactionTemplate tx;
    private final ZoneId zone;
    private final Clock clock;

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
        this.clock = Clock.system(zone);
    }

    /** @param finished 批次已遍历完成 @param written 本页写出行数（被实时覆盖的聚合不计） */
    public record PageResult(int written, boolean finished) {
    }

    /** outbox 写入与游标推进同事务；非 Bean 场景用显式 TransactionTemplate。 */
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
                            LocalDateTime.now(clock), LocalDateTime.now(clock));
                    return new PageResult(written, false);
                }
                Long nextScope = dataDomain.nextScope(tenantId, scopeId, scope);
                afterId = null;
                if (++emptySteps >= MAX_EMPTY_STEPS) {
                    // 停留在当前已检查的空范围并暂停（手动与定期一致），不跳过剩余范围，下个 tick 从当前范围之后继续。
                    LocalDateTime now = LocalDateTime.now(clock);
                    batchMapper.advance(batch.getId(), tenantId, scopeId, null, 0, now, now);
                    batchMapper.markStatus(batch.getId(), BatchStatus.PAUSED.code(), now);
                    return new PageResult(0, false);
                }
                scopeId = nextScope;
            }
            if (manual) {
                break;
            }
            tenantId = dataDomain.nextTenant(tenantId);
            if (tenantId != null && ++emptySteps >= MAX_EMPTY_STEPS) {
                LocalDateTime now = LocalDateTime.now(clock);
                batchMapper.advance(batch.getId(), tenantId, null, null, 0, now, now);
                return new PageResult(0, false);
            }
        }
        LocalDateTime now = LocalDateTime.now(clock);
        batchMapper.markStatus(batch.getId(), BatchStatus.DONE.code(), now);
        return new PageResult(0, true);
    }

    private int writeSnapshot(RepublishBatch batch, DataDomain<?> dataDomain, Long tenantId, List<Long> page) {
        Set<Long> skip = batch.getWatermarkStart() == null ? Set.of()
                : overrides.overridesSince(domain, batch.getWatermarkStart().atZone(zone)
                        .toInstant().toEpochMilli());
        List<Long> candidates = Batches.sortedDistinct(page.stream().filter(id -> !skip.contains(id)).toList());
        if (candidates.isEmpty()) {
            return 0;
        }
        if (tx == null) {
            Transactions.requireTransactionActive();
        }
        outboxWriter.lockVersions(domain, candidates);
        Map<Long, OutboxWrite> items = new LinkedHashMap<>();
        if (payloadMode.idMode()) {
            for (Long aggregateId : candidates) {
                items.put(aggregateId, new OutboxWrite(Operation.SNAPSHOT, BusConstants.EMPTY_OBJECT_JSON));
            }
        } else {
            Map<Long, ?> current = DomainSnapshots.load(dataDomain, candidates);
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
}
