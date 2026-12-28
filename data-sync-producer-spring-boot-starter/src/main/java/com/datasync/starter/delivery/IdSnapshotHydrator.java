package com.datasync.starter.delivery;

import com.datasync.common.envelope.EnvelopeCodec;
import com.datasync.common.envelope.Operation;
import com.datasync.common.envelope.PayloadMode;
import com.datasync.common.support.Texts;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.domain.DomainSnapshots;
import com.datasync.starter.entity.OutboxEntry;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * ID 模式在事务提交后、投递 Kafka 前回查对应域的完整快照。
 * PAYLOAD 模式原样返回；DELETE 不回查。
 *
 * @author yuan686
 */
public final class IdSnapshotHydrator {

    private final String domain;
    private final PayloadMode payloadMode;
    private final DataDomain<?> dataDomain;

    public IdSnapshotHydrator(String domain, PayloadMode payloadMode, DataDomain<?> dataDomain) {
        this.domain = domain;
        this.payloadMode = payloadMode == null ? PayloadMode.PAYLOAD : payloadMode;
        this.dataDomain = dataDomain;
    }

    /**
     * 按主键回查 ID 模式 outbox 行的完整快照并分类出可投递与可重试项
     * @param rows 待处理的 outbox 行
     */
    public HydrateOutcome fill(List<OutboxEntry> rows) {
        if (!payloadMode.idMode() || rows.isEmpty()) {
            return new HydrateOutcome(rows, List.of());
        }
        List<OutboxEntry> ready = new ArrayList<>();
        List<MessageDispatcher.Failure> retryable = new ArrayList<>();
        List<OutboxEntry> pending = new ArrayList<>();
        for (OutboxEntry row : rows) {
            if (row.operation() == Operation.DELETE) {
                ready.add(row);
            } else {
                pending.add(row);
            }
        }
        if (pending.isEmpty()) {
            return new HydrateOutcome(ready, retryable);
        }
        if (dataDomain == null) {
            for (OutboxEntry row : pending) {
                retryable.add(new MessageDispatcher.Failure(row, "数据域 " + domain + " 没有对应的 DataDomain，不能回查快照"));
            }
            return new HydrateOutcome(ready, retryable);
        }
        Map<Long, ?> loaded;
        try {
            loaded = DomainSnapshots.load(dataDomain, pending.stream().map(OutboxEntry::getAggregateId).distinct().toList());
        } catch (RuntimeException e) {
            String reason = "ID 模式回查快照失败：" + Texts.errorSummary(e);
            for (OutboxEntry row : pending) {
                retryable.add(new MessageDispatcher.Failure(row, reason));
            }
            return new HydrateOutcome(ready, retryable);
        }
        for (OutboxEntry row : pending) {
            Object snapshot = loaded.get(row.getAggregateId());
            if (snapshot == null) {
                retryable.add(new MessageDispatcher.Failure(row,
                        DomainSnapshots.missingMessage(domain, List.of(row.getAggregateId()))));
                continue;
            }
            row.setPayloadJson(EnvelopeCodec.writePayload(snapshot));
            ready.add(row);
        }
        return new HydrateOutcome(ready, retryable);
    }

    /**
     * ID 模式快照回填结果：可直接投递的行与需重试的失败项
     */
    public record HydrateOutcome(List<OutboxEntry> ready, List<MessageDispatcher.Failure> retryable) {
    }
}
