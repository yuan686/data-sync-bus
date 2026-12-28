package com.datasync.starter.cleanup;

import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.datasync.common.BusConstants;
import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.entity.RepublishBatch;
import com.datasync.starter.mapper.DeadLetterMapper;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.republish.BatchStatus;
import com.datasync.starter.republish.RepublishMapper;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;

import java.time.LocalDateTime;
import java.util.function.IntSupplier;

/**
 * 保留窗口外的清理：把已处理行置 {@code is_deleted=1}，分批有上限。
 *
 * <p>{@code physicalPurgeEnabled} 当前仅声明，物理删除尚未实现，打开开关也不会删除历史数据。</p>
 *
 * @author yuan686
 */
@Slf4j
public class OutboxCleaner {

    private static final int MAX_ROUNDS = 100;

    private final SyncProperties.Cleanup config;
    private final String domain;
    private final RedissonClient redisson;
    private final OutboxStore outboxStore;
    private final DeadLetterMapper deadLetterMapper;
    private final RepublishMapper batchMapper;
    private final String lockKey;

    public OutboxCleaner(SyncProperties properties, RedissonClient redisson, OutboxStore outboxStore,
                         DeadLetterMapper deadLetterMapper, RepublishMapper batchMapper) {
        this.config = properties.getCleanup();
        this.domain = properties.getDomain();
        this.redisson = redisson;
        this.outboxStore = outboxStore;
        this.deadLetterMapper = deadLetterMapper;
        this.batchMapper = batchMapper;
        this.lockKey = properties.cleanupLock(domain);
    }

    /**
     * 按保留期分批清理已投递 outbox 与死信历史
     */
    public void clean() {
        if (!config.isEnabled()) {
            return;
        }
        RLock lock = redisson.getLock(lockKey);
        try {
            if (!lock.tryLock()) {
                return;
            }
        } catch (RuntimeException e) {
            log.error("总线告警 {} 清理获取锁失败", domain, e);
            return;
        }
        try {
            int outbox = logicalDeleteOutbox();
            int dead = logicalDeleteDeadLetters();
            int batches = logicalDeleteBatches();
            log.info("总线 {} → 逻辑清理完成 outbox={} dead={} batches={}", domain, outbox, dead, batches);
        } catch (RuntimeException e) {
            log.error("总线告警 {} 逻辑清理失败", domain, e);
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private int logicalDeleteOutbox() {
        LocalDateTime cutoff = LocalDateTime.now().minusDays(config.getRetainDays());
        return cleanInRounds(() -> outboxStore.logicalDeleteHandledBefore(domain, cutoff, config.getBatchSize()));
    }

    private int logicalDeleteDeadLetters() {
        LocalDateTime cutoff = LocalDateTime.now().minusDays(config.getDeadRetainDays());
        return cleanInRounds(() -> deadLetterMapper.logicalDeleteBefore(domain, cutoff, config.getBatchSize()));
    }

    private int logicalDeleteBatches() {
        LocalDateTime cutoff = LocalDateTime.now().minusDays(config.getBatchRetainDays());
        return cleanInRounds(() -> batchMapper.update(null, new LambdaUpdateWrapper<RepublishBatch>()
                .eq(RepublishBatch::getDomain, domain)
                .eq(RepublishBatch::getStatus, BatchStatus.DONE.code())
                .lt(RepublishBatch::getFinishedTime, cutoff)
                .eq(RepublishBatch::getIsDeleted, BusConstants.NOT_DELETED)
                .set(RepublishBatch::getIsDeleted, BusConstants.DELETED)
                .last("LIMIT " + config.getBatchSize())));
    }

    /** 按批清理，单批不足上限或达到轮数上限时结束，避免无界循环。 */
    private int cleanInRounds(IntSupplier round) {
        int batchSize = config.getBatchSize();
        int total = 0;
        int deleted;
        int rounds = 0;
        do {
            deleted = round.getAsInt();
            total += deleted;
        } while (deleted >= batchSize && ++rounds < MAX_ROUNDS);
        return total;
    }
}
