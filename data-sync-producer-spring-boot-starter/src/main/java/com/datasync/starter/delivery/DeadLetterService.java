package com.datasync.starter.delivery;

import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.support.BusConstants;
import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.entity.DeadLetter;
import com.datasync.starter.entity.OutboxEntry;
import com.datasync.starter.mapper.DeadLetterMapper;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.support.BusinessException;
import com.datasync.starter.support.SnowflakeIdGenerator;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 死信列表与人工重放。重放保留原 {@code event_id}，不产生新身份。
 *
 * <p>starter 不提供 HTTP 接口。接入服务应按自身鉴权暴露查询与重放，并校验死信归属。</p>
 *
 * @author yuan686
 */
public class DeadLetterService {

    private static final int MAX_LIST_LIMIT = BusConstants.MAX_BATCH_SIZE;
    private static final int REPLAY_PENDING = 0;

    private final DeadLetterMapper mapper;
    private final OutboxStore outboxStore;
    private final SnowflakeIdGenerator ids;
    private final int shardCount;

    /**
     * 不配置发号器与分片数时，重建 outbox 行要求 {@code event_id} 为数字，分片数按 8。
     */
    public DeadLetterService(DeadLetterMapper mapper, OutboxStore outboxStore) {
        this(mapper, outboxStore, null, SyncProperties.Publisher.DEFAULT_SHARD_COUNT);
    }

    /**
     * @param mapper      死信表
     * @param outboxStore outbox 存储
     * @param ids         重建 outbox 行时的发号器；{@code event_id} 不是数字时必须提供
     * @param shardCount  重建时计算分片号
     */
    public DeadLetterService(DeadLetterMapper mapper, OutboxStore outboxStore, SnowflakeIdGenerator ids,
                             int shardCount) {
        this.mapper = mapper;
        this.outboxStore = outboxStore;
        this.ids = ids;
        this.shardCount = shardCount;
    }

    /**
     * 列出指定域中待重放的死信，按进入死信时间升序。
     *
     * @param domain 数据域
     * @param limit  最多返回条数，会被限制到 1~1000
     * @return 待重放死信；没有时返回空列表
     */
    public List<DeadLetter> listPending(String domain, int limit) {
        return mapper.listPending(domain, Math.max(1, Math.min(limit, MAX_LIST_LIMIT)));
    }

    /**
     * 重放一条待处理死信。原 outbox 行仍在则原地复位，已被物理清理则按死信快照重建一行，
     * {@code event_id} 始终不变。
     *
     * @param deadLetterId 死信表主键
     * @return 本次完成重放为 {@code true}；死信不存在或 {@code replay_status != 0} 为 {@code false}
     * @throws BusinessException 需要重建 outbox 行，但 {@code event_id} 不是数字且未配置发号器
     */
    @Transactional(rollbackFor = Exception.class)
    public boolean replay(long deadLetterId) {
        DeadLetter letter = mapper.selectById(deadLetterId);
        if (letter == null || !Integer.valueOf(REPLAY_PENDING).equals(letter.getReplayStatus())) {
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
