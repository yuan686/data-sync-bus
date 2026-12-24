package com.datasync.starter.delivery;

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

import java.util.Collection;
import java.util.List;
import java.util.UUID;

/**
 * relay 状态推进：领取、发送结果回写、死信落库与租约回收。
 *
 * <p>由域工厂按域创建、非 Spring Bean，因此用显式 {@link TransactionTemplate} 划定事务边界
 * （TXN-002/003），不用依赖 AOP 代理；领取与置 INFLIGHT 同事务，发送结果回写与死信落库同事务；
 * 事务内无 sleep、无无界循环（TXN-004）。租约与回写一律用库时钟。</p>
 */
@Slf4j
public class RelayStateService {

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
                if (!deadlock(e) || ++attempt >= 3) {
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

    @SuppressWarnings("unchecked")
    public List<OutboxEntry> claim(String domain, int shard, int limit, long leaseMs) {
        List<OutboxEntry>[] holder = new List[1];
        inTransaction(() -> {
            List<OutboxEntry> rows = List.of();
            for (int tier = 1; tier <= 3 && rows.isEmpty(); tier++) {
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

    public int renewLease(Collection<Long> ids, String token, long leaseMs) {
        int[] updated = new int[1];
        inTransaction(() -> updated[0] = outboxStore.renewLease(ids, token, leaseMs));
        return updated[0];
    }

    public void markSent(Collection<Long> ids, String token) {
        inTransaction(() -> {
            int updated = outboxStore.markSent(ids, token);
            if (updated != ids.size()) {
                throw new IllegalStateException("markSent 行数不足 expected=" + ids.size()
                        + " updated=" + updated + " token=" + token + "，回滚以免退避失效");
            }
        });
    }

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
            for (DeadLetter letter : letters) {
                letter.setId(ids.nextId());
                try {
                    deadLetterMapper.insert(letter);
                } catch (DuplicateKeyException e) {
                    log.warn("总线 死信已存在 eventId={}，继续按 token 标记 DEAD", letter.getEventId());
                }
            }
            int updated = outboxStore.markDead(outboxIds, token, error);
            if (updated != outboxIds.size()) {
                throw new IllegalStateException("markDead 行数不足 expected=" + outboxIds.size()
                        + " updated=" + updated + "，回滚以免死信与 outbox 脱节");
            }
        });
    }

    public int sweepExpiredLeases(String domain) {
        int[] count = new int[1];
        inTransaction(() -> count[0] = outboxStore.sweepExpiredLeases(domain));
        return count[0];
    }
}
