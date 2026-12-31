package com.datasync.starter.mapper;

import com.baomidou.mybatisplus.annotation.InterceptorIgnore;
import com.datasync.starter.entity.OutboxEntry;
import com.datasync.starter.outbox.OutboxStore;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

/**
 * bus_outbox 映射，跨租户执行；所有 SQL 在同名 XML 中，参数一律 #{} 绑定。
 *
 * @author yuan686
 */
@Mapper
@InterceptorIgnore(tenantLine = "true")
public interface OutboxMapper extends OutboxStore {

    @Override
    int insert(@Param("rows") java.util.Collection<OutboxEntry> rows);

    @Override
    java.util.List<OutboxEntry> selectClaimable(@Param("domain") String domain, @Param("shard") int shard,
                                                @Param("limit") int limit);

    @Override
    int markInflight(@Param("ids") java.util.Collection<Long> ids, @Param("token") String token,
                     @Param("leaseMs") long leaseMs);

    @Override
    int renewLease(@Param("ids") java.util.Collection<Long> ids, @Param("token") String token,
                   @Param("leaseMs") long leaseMs);

    @Override
    int markSent(@Param("ids") java.util.Collection<Long> ids, @Param("token") String token);

    @Override
    int markRetryBatch(@Param("items") java.util.Collection<com.datasync.starter.outbox.RetryMark> items,
                       @Param("token") String token, @Param("error") String error);

    @Override
    int markDead(@Param("ids") java.util.Collection<Long> ids, @Param("token") String token,
                 @Param("error") String error);

    @Override
    int sweepExpiredLeases(@Param("domain") String domain, @Param("limit") int limit);

    @Override
    long countPending(@Param("domain") String domain);

    @Override
    long countPendingBySource(@Param("domain") String domain, @Param("source") String source);

    @Override
    Long oldestPendingSeconds(@Param("domain") String domain);

    @Override
    long countDead(@Param("domain") String domain);

    @Override
    Integer maxAttempts(@Param("domain") String domain);

    @Override
    int countOpenShardAtLeast(@Param("domain") String domain, @Param("shardCount") int shardCount);

    @Override
    int countMismatchedShard(@Param("domain") String domain, @Param("shardCount") int shardCount);

    @Override
    int logicalDeleteHandledBefore(@Param("domain") String domain, @Param("cutoff") java.time.LocalDateTime cutoff,
                                   @Param("limit") int limit);

    @Override
    int restoreByEventId(@Param("eventId") String eventId, @Param("shardCount") int shardCount);
}
