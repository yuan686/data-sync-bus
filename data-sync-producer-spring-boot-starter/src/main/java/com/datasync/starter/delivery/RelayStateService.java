package com.datasync.starter.delivery;

import com.datasync.common.support.Batches;
import com.datasync.common.support.BusConstants;
import com.datasync.starter.entity.DeadLetter;
import com.datasync.starter.entity.OutboxEntry;
import com.datasync.starter.mapper.DeadLetterMapper;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.outbox.RetryMark;
import com.datasync.starter.support.SnowflakeIdGenerator;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.PessimisticLockingFailureException;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

/**
 * relay 状态推进：领取、发送结果回写、死信落库与租约回收。
 *
 * <p>组件由域工厂创建，使用 {@link TransactionTemplate} 显式管理事务。
 * 领取与标记 INFLIGHT 在同一事务内完成，发送结果回写与死信写入也在同一事务内完成。
 * 事务内不休眠，循环有次数上限。租约和回写时间使用数据库时钟。</p>
 *
 * @author yuan686
 */
@Slf4j
public class RelayStateService {

    private static final int TXN_MAX_ATTEMPTS = 3;
    private static final int DEAD_LETTER_CHUNK = BusConstants.CHUNK_SIZE;
    private static final int CLAIM_MAX_TIER = 3;

    private final OutboxStore outboxStore;
    private final DeadLetterMapper deadLetterMapper;
    private final SnowflakeIdGenerator ids;
    private final TransactionTemplate tx;

    public RelayStateService(OutboxStore outboxStore, DeadLetterMapper deadLetterMapper, SnowflakeIdGenerator ids) {
        this(outboxStore, deadLetterMapper, ids, null);
    }

    public RelayStateService(OutboxStore outboxStore, DeadLetterMapper deadLetterMapper, SnowflakeIdGenerator ids,
                             TransactionTemplate tx) {
        this.outboxStore = outboxStore;
        this.deadLetterMapper = deadLetterMapper;
        this.ids = ids;
        this.tx = tx;
    }

    private void inTransaction(Runnable action) {
        int attempt = 0;
        while (true) {
            try {
                if (tx == null) {
                    action.run();
                } else {
                    tx.executeWithoutResult(status -> action.run());
                }
                return;
            } catch (RuntimeException e) {
                if (!deadlock(e) || ++attempt >= TXN_MAX_ATTEMPTS) {
                    throw e;
                }
                log.warn("总线 状态回写遇到死锁，立即重试 attempt={}", attempt);
            }
        }
    }

    private static boolean deadlock(Throwable error) {
        while (error != null) {
            if (error instanceof PessimisticLockingFailureException) {
                return true;
            }
            error = error.getCause();
        }
        return false;
    }

    /**
     * 在事务中按到期优先级领取有界数量的 outbox 行并置为发送中
     * @param domain 数据域名称
     * @param shard 分片编号
     * @param limit 最大条数
     * @param leaseMs 租约时长（毫秒）
     */
    @SuppressWarnings("unchecked")
    public List<OutboxEntry> claim(String domain, int shard, int limit, long leaseMs) {
        List<OutboxEntry>[] holder = new List[1];
        inTransaction(() -> {
            List<OutboxEntry> rows = List.of();
            for (int tier = 1; tier <= CLAIM_MAX_TIER && rows.isEmpty(); tier++) {
                rows = outboxStore.selectClaimable(domain, shard, limit, tier);
            }
            holder[0] = rows;
            if (rows.isEmpty()) {
                return;
            }
            String token = UUID.randomUUID().toString().replace("-", "");
            int updated = outboxStore.markInflight(rows.stream().map(OutboxEntry::getId).toList(), token, leaseMs);
            if (updated != rows.size()) {
                throw new IllegalStateException("领取 outbox 行未全部置 INFLIGHT: expected=" + rows.size()
                        + " updated=" + updated);
            }
            rows.forEach(row -> row.setClaimToken(token));
        });
        return holder[0];
    }

    /**
     * 续期指定领取令牌下的 outbox 租约
     * @param ids 主键集合
     * @param token 领取令牌
     * @param leaseMs 租约时长（毫秒）
     * @return 续期成功的行数
     */
    public int renewLease(Collection<Long> ids, String token, long leaseMs) {
        int[] updated = new int[1];
        inTransaction(() -> updated[0] = outboxStore.renewLease(ids, token, leaseMs));
        return updated[0];
    }

    /**
     * 按领取令牌将 outbox 行标记为已投递，行数不符时回滚
     * @param ids 主键集合
     * @param token 领取令牌
     */
    public void markSent(Collection<Long> ids, String token) {
        inTransaction(() -> {
            int updated = outboxStore.markSent(ids, token);
            if (updated != ids.size()) {
                throw new IllegalStateException("markSent 行数不足 expected=" + ids.size()
                        + " updated=" + updated + " token=" + token + "，回滚以免退避失效");
            }
        });
    }

    /**
     * 按领取令牌批量写入可重试退避信息
     * @param items 待处理条目
     * @param token 领取令牌
     * @param error 失败原因
     */
    public void markRetry(Collection<RetryMark> items, String token, String error) {
        inTransaction(() -> {
            int updated = outboxStore.markRetryBatch(items, token, error);
            if (updated != items.size()) {
                throw new IllegalStateException("markRetry 行数不足 expected=" + items.size()
                        + " updated=" + updated + " token=" + token + "，回滚以免退避失效");
            }
        });
    }

    /** 死信与状态回写同事务：保留原 event_id 与完整 payload，供人工重放。 */
    public void markDead(Collection<DeadLetter> letters, Collection<Long> outboxIds, String token, String error) {
        inTransaction(() -> {
            insertDeadLetters(letters);
            int updated = outboxStore.markDead(outboxIds, token, error);
            if (updated != outboxIds.size()) {
                throw new IllegalStateException("markDead 行数不足 expected=" + outboxIds.size()
                        + " updated=" + updated + "，回滚以免死信与 outbox 脱节");
            }
        });
    }

    /** 死信按 500 行一批批量插入；仅当批次内出现重复事件时退回逐条定位冲突，保证幂等语义。 */
    private void insertDeadLetters(Collection<DeadLetter> letters) {
        List<DeadLetter> all = new ArrayList<>(letters);
        for (DeadLetter letter : all) {
            letter.setId(ids.nextId());
        }
        Batches.forEachChunk(all, DEAD_LETTER_CHUNK, chunk -> {
            try {
                deadLetterMapper.batchInsert(chunk);
            } catch (DuplicateKeyException e) {
                for (DeadLetter letter : chunk) {
                    try {
                        deadLetterMapper.insert(letter);
                    } catch (DuplicateKeyException duplicate) {
                        log.warn("总线 死信已存在 eventId={}，继续按 token 标记 DEAD", letter.getEventId());
                    }
                }
            }
        });
    }

    /**
     * 扫描并释放指定域中租约已过期的发送中行
     * @param domain 数据域名称
     */
    public int sweepExpiredLeases(String domain) {
        int[] count = new int[1];
        inTransaction(() -> count[0] = outboxStore.sweepExpiredLeases(domain));
        return count[0];
    }
}
