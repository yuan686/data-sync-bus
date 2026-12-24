package com.datasync.starter.delivery;

import com.datasync.common.MessageEnvelope;
import com.datasync.starter.entity.DeadLetter;
import com.datasync.starter.entity.OutboxEntry;
import com.datasync.starter.mapper.DeadLetterMapper;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.support.BusinessException;
import com.datasync.starter.support.SnowflakeIdGenerator;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

/** 死信列表与人工重放：重放保留原 event_id，不产生新身份。 */
public class DeadLetterService {

    private static final int MAX_LIST_LIMIT = 1000;

    private final DeadLetterMapper mapper;
    private final OutboxStore outboxStore;
    private final SnowflakeIdGenerator ids;
    private final int shardCount;

    public DeadLetterService(DeadLetterMapper mapper, OutboxStore outboxStore) {
        this(mapper, outboxStore, null, 8);
    }

    public DeadLetterService(DeadLetterMapper mapper, OutboxStore outboxStore, SnowflakeIdGenerator ids,
                             int shardCount) {
        this.mapper = mapper;
        this.outboxStore = outboxStore;
        this.ids = ids;
        this.shardCount = shardCount;
    }

    public List<DeadLetter> listPending(String domain, int limit) {
        return mapper.listPending(domain, Math.max(1, Math.min(limit, MAX_LIST_LIMIT)));
    }

    /** 原 outbox 行仍在则原地复位，已被物理清理则按死信快照重建一行，event_id 始终不变。 */
    @Transactional(rollbackFor = Exception.class)
    public boolean replay(long deadLetterId) {
        DeadLetter letter = mapper.selectById(deadLetterId);
        if (letter == null || !Integer.valueOf(0).equals(letter.getReplayStatus())) {
            return false;
        }
        if (outboxStore.restoreByEventId(letter.getEventId(), shardCount) == 0) {
            OutboxEntry row = new OutboxEntry();
            row.setId(ids == null ? parseId(letter.getEventId()) : ids.nextId());
            row.setEventId(letter.getEventId());
            row.setTenantId(letter.getTenantId());
            row.setDomain(letter.getDomain());
            row.setAggregateId(letter.getAggregateId());
            row.setAggregateVersion(letter.getAggregateVersion());
            row.setShard(Math.floorMod(letter.getAggregateId(), shardCount));
            row.setOp(letter.getOp());
            row.setSource(letter.getSource());
            row.setPayloadJson(letter.getPayloadJson());
            row.setSchemaVersion(letter.getSchemaVersion() == null
                    ? MessageEnvelope.SCHEMA_VERSION : letter.getSchemaVersion());
            row.setTraceId(letter.getTraceId());
            outboxStore.insert(List.of(row));
        }
        return mapper.markReplayed(deadLetterId, LocalDateTime.now()) > 0;
    }

    private static long parseId(String eventId) {
        try {
            return Long.parseLong(eventId);
        } catch (NumberFormatException e) {
            throw new BusinessException("死信事件编号不是数字，无法重建 outbox 记录，请配置 SnowflakeIdGenerator 后重试: "
                    + eventId);
        }
    }
}
