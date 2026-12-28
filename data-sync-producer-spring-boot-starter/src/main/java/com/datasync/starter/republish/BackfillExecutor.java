package com.datasync.starter.republish;

import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.conditions.update.LambdaUpdateWrapper;
import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.support.BusConstants;
import com.datasync.common.support.Texts;
import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.entity.RepublishBatch;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.support.SnowflakeIdGenerator;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;

import java.time.Clock;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.List;
import java.util.UUID;

/**
 * 分块增量回填执行器：调度、抢执行权、速率/窗口/背压控制；真正的快照写入与游标推进
 * 由 {@link BackfillPageWriter} 在同一事务完成。回填事件与实时事件走同一 outbox 与 relay。
 *
 * @author yuan686
 */
@Slf4j
public class BackfillExecutor {

    private static final long MILLIS_PER_SECOND = 1000L;
    private static final List<String> TRIGGER_PRIORITY =
            List.of(RepublishBatch.TRIGGER_MANUAL, RepublishBatch.TRIGGER_SCHEDULED);

    private final SyncProperties.Republish config;
    private final String domain;
    private final String lockKey;
    private final RedissonClient redisson;
    private final RepublishMapper batchMapper;
    private final DataDomain<?> dataDomain;
    private final OutboxStore outboxStore;
    private final BackfillPageWriter pageWriter;
    private final RealtimeOverrideTracker overrides;
    private final SnowflakeIdGenerator ids;
    private final Clock clock;

    public BackfillExecutor(SyncProperties properties, RedissonClient redisson, RepublishMapper batchMapper,
                            DataDomain<?> dataDomain, OutboxStore outboxStore, BackfillPageWriter pageWriter,
                            RealtimeOverrideTracker overrides, SnowflakeIdGenerator ids) {
        this.config = properties.getRepublish();
        this.domain = properties.getDomain();
        this.lockKey = properties.republishLock(domain);
        this.redisson = redisson;
        this.batchMapper = batchMapper;
        this.dataDomain = dataDomain;
        this.outboxStore = outboxStore;
        this.pageWriter = pageWriter;
        this.overrides = overrides;
        this.ids = ids;
        this.clock = Clock.system(ZoneId.of(config.getZone()));
    }

    /** 定期建批：开关关闭、已有未完成定期批次、距上一轮完成不足 intervalDays 天时不建。 */
    public void createScheduledBatch() {
        if (!config.isEnabled()) {
            return;
        }
        RLock lock = redisson.getLock(lockKey + ":create");
        try {
            if (!lock.tryLock()) {
                return;
            }
        } catch (RuntimeException e) {
            log.error("总线告警 {} 定期回填建批获取锁失败", domain, e);
            return;
        }
        try {
            if (hasUnfinishedScheduled() || hasRecentScheduled()) {
                return;
            }
            RepublishBatch batch = new RepublishBatch();
            batch.setId(ids.nextId());
            batch.setDomain(domain);
            batch.setTriggerType(RepublishBatch.TRIGGER_SCHEDULED);
            batch.setNightOnly(RepublishBatch.NIGHT_ONLY_TRUE);
            batch.setStatus(BatchStatus.WAITING.code());
            batch.setSnapshotId(UUID.randomUUID().toString());
            batch.setWatermarkStart(LocalDateTime.now(clock));
            batch.setTotalCount(dataDomain.count(null, null));
            batch.setWrittenCount(0L);
            batch.setFailCount(0);
            batchMapper.insert(batch);
            log.info("总线 {} → 已建定期回填批次 batchId={} totalCount={}", domain, batch.getId(), batch.getTotalCount());
        } catch (RuntimeException e) {
            log.error("总线告警 {} 定期回填建批失败", domain, e);
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    /** 同一域仍有未完成的定期批次时不重复建批。 */
    private boolean hasUnfinishedScheduled() {
        Long unfinished = batchMapper.selectCount(scheduledQuery()
                .in(RepublishBatch::getStatus, BatchStatus.WAITING.code(), BatchStatus.RUNNING.code(),
                        BatchStatus.PAUSED.code()));
        return unfinished != null && unfinished > 0;
    }

    /** 距上一轮定期回填完成不足间隔天数时不建批。 */
    private boolean hasRecentScheduled() {
        Long recent = batchMapper.selectCount(scheduledQuery()
                .eq(RepublishBatch::getStatus, BatchStatus.DONE.code())
                .ge(RepublishBatch::getFinishedTime, LocalDateTime.now(clock).minusDays(config.getIntervalDays())));
        return recent != null && recent > 0;
    }

    private LambdaQueryWrapper<RepublishBatch> scheduledQuery() {
        return new LambdaQueryWrapper<RepublishBatch>()
                .eq(RepublishBatch::getDomain, domain)
                .eq(RepublishBatch::getTriggerType, RepublishBatch.TRIGGER_SCHEDULED)
                .eq(RepublishBatch::getIsDeleted, BusConstants.NOT_DELETED);
    }

    /** 执行一个时间片；调度由装配层触发，本类不带调度注解。 */
    public void tick() {
        RLock lock = redisson.getLock(lockKey);
        try {
            if (!lock.tryLock()) {
                return;
            }
        } catch (RuntimeException e) {
            log.error("总线告警 {} 回填执行器获取锁失败", domain, e);
            return;
        }
        try {
            run(System.currentTimeMillis() + config.getRunBudgetMs());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException e) {
            log.error("总线告警 {} 回填执行器异常", domain, e);
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    private void run(long deadline) throws InterruptedException {
        boolean inWindow = inWindow(LocalTime.now(clock));
        if (!inWindow) {
            pauseNightOnly();
        }
        int chunk = Math.max(1, Math.min(config.getPageSize(), config.getRatePerSecond()));
        while (System.currentTimeMillis() < deadline) {
            RepublishBatch batch = pick(inWindow);
            if (batch == null) {
                return;
            }
            if (outboxStore.countPendingBySource(domain, ChangeSource.REPUBLISH.name()) > config.getBackpressure()) {
                return;
            }
            long start = System.currentTimeMillis();
            BackfillPageWriter.PageResult result;
            try {
                result = pageWriter.writePage(batch, dataDomain, chunk, RepublishService.fromJson(batch.getScopeIds()));
            } catch (RuntimeException e) {
                onFailure(batch, e);
                return;
            }
            if (result.finished()) {
                overrides.clear(domain);
            }
            if (result.written() > 0) {
                long wait = result.written() * MILLIS_PER_SECOND / config.getRatePerSecond()
                        - (System.currentTimeMillis() - start);
                if (wait > 0) {
                    Thread.sleep(wait);
                }
            }
            if (inWindow != inWindow(LocalTime.now(clock))) {
                return;
            }
        }
    }

    /** 手动批次优先，同类按创建先后；窗口外只取不限夜间的批次。 */
    private RepublishBatch pick(boolean inWindow) {
        RepublishBatch picked = null;
        for (String trigger : TRIGGER_PRIORITY) {
            picked = batchMapper.selectOne(new LambdaQueryWrapper<RepublishBatch>()
                    .eq(RepublishBatch::getDomain, domain)
                    .eq(RepublishBatch::getIsDeleted, BusConstants.NOT_DELETED)
                    .eq(RepublishBatch::getTriggerType, trigger)
                    .in(RepublishBatch::getStatus, BatchStatus.WAITING.code(), BatchStatus.RUNNING.code(),
                            BatchStatus.PAUSED.code())
                    .eq(!inWindow, RepublishBatch::getNightOnly, RepublishBatch.NIGHT_ONLY_FALSE)
                    .orderByAsc(RepublishBatch::getId)
                    .last("LIMIT 1"));
            if (picked != null) {
                break;
            }
        }
        if (picked != null) {
            batchMapper.pauseRunning(domain, picked.getId(), LocalDateTime.now(clock));
        }
        return picked;
    }

    private void pauseNightOnly() {
        batchMapper.update(null, new LambdaUpdateWrapper<RepublishBatch>()
                .eq(RepublishBatch::getDomain, domain)
                .eq(RepublishBatch::getStatus, BatchStatus.RUNNING.code())
                .eq(RepublishBatch::getNightOnly, RepublishBatch.NIGHT_ONLY_TRUE)
                .set(RepublishBatch::getStatus, BatchStatus.PAUSED.code()));
    }

    private void onFailure(RepublishBatch batch, RuntimeException e) {
        int failCount = (batch.getFailCount() == null ? 0 : batch.getFailCount()) + 1;
        String error = Texts.errorSummary(e);
        boolean failed = failCount >= config.getMaxFailCount();
        try {
            batchMapper.recordFailure(batch.getId(), failCount, error, failed ? BatchStatus.FAILED.code() : null);
        } catch (RuntimeException ex) {
            log.warn("总线 {} → 记录回填失败原因失败 batchId={}", domain, batch.getId(), ex);
        }
        if (failed) {
            log.error("总线告警 {} 回填批次连续失败 {} 次已置 FAILED batchId={}", domain, failCount, batch.getId(), e);
        } else {
            log.warn("总线 {} → 回填批次写入失败，下次从游标继续 batchId={} failCount={}",
                    domain, batch.getId(), failCount, e);
        }
    }

    /** 夜间窗口判断：start 晚于 end 表示跨天窗口，用 OR 命中两段。 */
    boolean inWindow(LocalTime now) {
        LocalTime start = config.getWindowStart();
        LocalTime end = config.getWindowEnd();
        if (start.isBefore(end)) {
            return !now.isBefore(start) && now.isBefore(end);
        }
        return !now.isBefore(start) || now.isBefore(end);
    }
}
