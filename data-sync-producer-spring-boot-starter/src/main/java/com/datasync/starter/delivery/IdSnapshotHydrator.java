package com.datasync.starter.delivery;

import com.datasync.common.EnvelopeCodec;
import com.datasync.common.Operation;
import com.datasync.common.PayloadMode;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.entity.OutboxEntry;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * ID 模式在事务提交后、投递 Kafka 前回查对应域的完整快照。
 * PAYLOAD 模式原样返回；DELETE 不回查。
 *
 * @author yuan686
 */
public final class IdSnapshotHydrator {

    /** 回查快照的 IN 上限。 */
    static final int SNAPSHOT_CHUNK = 500;

    private final String domain;
    private final PayloadMode payloadMode;
    private final DataDomain<?> dataDomain;

    public IdSnapshotHydrator(String domain, PayloadMode payloadMode, DataDomain<?> dataDomain) {
        this.domain = domain;
        this.payloadMode = payloadMode == null ? PayloadMode.PAYLOAD : payloadMode;
        this.dataDomain = dataDomain;
    }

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
            loaded = load(pending.stream().map(OutboxEntry::getAggregateId).distinct().toList());
        } catch (RuntimeException e) {
            String reason = "ID 模式回查快照失败：" + e.getClass().getSimpleName() + ": " + e.getMessage();
            for (OutboxEntry row : pending) {
                retryable.add(new MessageDispatcher.Failure(row, reason));
            }
            return new HydrateOutcome(ready, retryable);
        }
        for (OutboxEntry row : pending) {
            Object snapshot = loaded.get(row.getAggregateId());
            if (snapshot == null) {
                retryable.add(new MessageDispatcher.Failure(row,
                        "数据域 " + domain + " 未查到主键 [" + row.getAggregateId() + "] 的快照"));
                continue;
            }
            row.setPayloadJson(EnvelopeCodec.writePayload(snapshot));
            ready.add(row);
        }
        return new HydrateOutcome(ready, retryable);
    }

    private Map<Long, Object> load(List<Long> ids) {
        Map<Long, Object> loaded = new LinkedHashMap<>();
        for (int from = 0; from < ids.size(); from += SNAPSHOT_CHUNK) {
            List<Long> chunk = ids.subList(from, Math.min(from + SNAPSHOT_CHUNK, ids.size()));
            loaded.putAll(dataDomain.loadSnapshot(chunk));
        }
        return loaded;
    }

    public record HydrateOutcome(List<OutboxEntry> ready, List<MessageDispatcher.Failure> retryable) {
    }
}
