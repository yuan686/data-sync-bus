package com.datasync.starter.outbox;

import com.datasync.starter.entity.OutboxEntry;

import java.time.LocalDateTime;
import java.util.Collection;
import java.util.List;

/**
 * outbox 持久化端口：投递逻辑只依赖此接口，便于替换存储与单元测试。
 *
 * <p>内部实现，不属于接入方稳定 API。</p>
 *
 * @author yuan686
 */
public interface OutboxStore {

    int insert(Collection<OutboxEntry> rows);

    /**
     * 按域、分片一次领取同聚合队头（重试/回收 > CHANGE > REPUBLISH），调用方须在同一事务内用
     * {@link #markInflight} 条件更新完成抢占。
     */
    List<OutboxEntry> selectClaimable(String domain, int shard, int limit);

    int markInflight(Collection<Long> ids, String token, long leaseMs);

    int renewLease(Collection<Long> ids, String token, long leaseMs);

    int markSent(Collection<Long> ids, String token);

    int markRetryBatch(Collection<RetryMark> items, String token, String error);

    int markDead(Collection<Long> ids, String token, String error);

    /**
     * 回收该域过期 INFLIGHT 租约，防止线程崩溃后永久卡住。时钟取库 {@code NOW(3)}。
     *
     * <p>按 {@code limit} 有界回收：积压很大时分轮回收，避免单条 UPDATE 长时间持锁，
     * 与按主键领取的写路径形成交叉加锁顺序；返回本次实际回收行数，未满 limit 表示本轮已回收完。</p>
     */
    int sweepExpiredLeases(String domain, int limit);

    long countPending(String domain);

    long countPendingBySource(String domain, String source);

    Long oldestPendingSeconds(String domain);

    /** 尚未重放的死信行数。进入死信时行已被逻辑删除，不能再按 is_deleted=0 过滤。 */
    long countDead(String domain);

    Integer maxAttempts(String domain);

    /** 未完成且 shard &gt;= shardCount 的行数；改分片数后旧行会饿死，启动时据此拒绝。 */
    int countOpenShardAtLeast(String domain, int shardCount);

    /** 未完成且 shard 与当前分片数计算不一致的行数；覆盖增大分片数的情况。 */
    int countMismatchedShard(String domain, int shardCount);

    /** 兼容历史已处理行：终态 SENT/DEAD 已在状态回写时置 is_deleted=1，本方法兜底批量补置。 */
    int logicalDeleteHandledBefore(String domain, LocalDateTime cutoff, int limit);

    /** 死信重放：按 event_id 匹配原 outbox 行（不论 is_deleted），原地复位为 PENDING 并保留原身份。 */
    int restoreByEventId(String eventId, int shardCount);
}
