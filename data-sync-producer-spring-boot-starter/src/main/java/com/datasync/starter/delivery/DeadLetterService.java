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
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.LocalDateTime;
import java.util.List;

/**
 * 死信列表与人工重放。重放保留原 {@code event_id}，不产生新身份。
 *
 * <p>starter 不提供 HTTP 接口。接入服务应按自身鉴权暴露查询与重放，并校验死信归属。</p>
 *
 * <p>重放使用显式 {@link TransactionTemplate}（随总线数据源绑定）而非依赖全局事务管理器的
 * {@code @Transactional}，保证多数据源场景下 outbox 复位与死信状态回写仍在同一事务内。</p>
 *
 * @author yuan686
 */
@Slf4j
public class DeadLetterService {

    private static final int MAX_LIST_LIMIT = BusConstants.MAX_BATCH_SIZE;
    private static final int REPLAY_PENDING = 0;

    private final DeadLetterMapper mapper;
    private final OutboxStore outboxStore;
    private final SnowflakeIdGenerator ids;
    private final int shardCount;
    private final TransactionTemplate tx;

    /**
     * 不配置发号器与分片数时，重建 outbox 行要求 {@code event_id} 为数字，分片数按 8。
     */
    public DeadLetterService(DeadLetterMapper mapper, OutboxStore outboxStore) {
        this(mapper, outboxStore, null, SyncProperties.Publisher.DEFAULT_SHARD_COUNT, null);
    }

    /**
     * @param mapper      死信表
     * @param outboxStore outbox 存储
     * @param ids         重建 outbox 行时的发号器；{@code event_id} 不是数字时必须提供
     * @param shardCount  重建时计算分片号
     */
    public DeadLetterService(DeadLetterMapper mapper, OutboxStore outboxStore, SnowflakeIdGenerator ids,
                             int shardCount) {
        this(mapper, outboxStore, ids, shardCount, null);
    }

    /**
     * @param mapper      死信表
     * @param outboxStore outbox 存储
     * @param ids         重建 outbox 行时的发号器；{@code event_id} 不是数字时必须提供
     * @param shardCount  重建时计算分片号
     * @param tx          与总线同数据源的事务模板；为空时直接执行（仅用于单元测试或调用方已开启事务）
     */
    public DeadLetterService(DeadLetterMapper mapper, OutboxStore outboxStore, SnowflakeIdGenerator ids,
                             int shardCount, TransactionTemplate tx) {
        this.mapper = mapper;
        this.outboxStore = outboxStore;
        this.ids = ids;
        this.shardCount = shardCount;
        this.tx = tx;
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
     * {@code event_id} 始终不变。并发重放同一死信时只有一个调用方完成重放，其余返回 {@code false}。
     *
     * @param deadLetterId 死信表主键
     * @return 本次完成重放为 {@code true}；死信不存在、{@code replay_status != 0} 或并发重放未命中为 {@code false}
     * @throws BusinessException 需要重建 outbox 行，但 {@code event_id} 不是数字且未配置发号器
     */
    public boolean replay(long deadLetterId) {
        try {
            if (tx == null) {
                return executeReplay(deadLetterId) == ReplayOutcome.DONE;
            }
            ReplayOutcome outcome = tx.execute(status -> {
                ReplayOutcome result = executeReplay(deadLetterId);
                if (result == ReplayOutcome.LOST_RACE) {
                    // 并发重放已被其它事务抢先完成：回滚本次对 outbox 行的复位/重建，保持幂等。
                    status.setRollbackOnly();
                }
                return result;
            });
            return outcome == ReplayOutcome.DONE;
        } catch (DuplicateKeyException e) {
            log.warn("死信 {} 并发重放冲突，本次未完成重放", deadLetterId, e);
            return false;
        }
    }

    private ReplayOutcome executeReplay(long deadLetterId) {
        DeadLetter letter = mapper.selectById(deadLetterId);
        if (letter == null || !Integer.valueOf(REPLAY_PENDING).equals(letter.getReplayStatus())) {
            return ReplayOutcome.NOT_PENDING;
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
        if (mapper.markReplayed(deadLetterId, LocalDateTime.now()) == 0) {
            return ReplayOutcome.LOST_RACE;
        }
        return ReplayOutcome.DONE;
    }

    private enum ReplayOutcome {
        DONE, NOT_PENDING, LOST_RACE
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
