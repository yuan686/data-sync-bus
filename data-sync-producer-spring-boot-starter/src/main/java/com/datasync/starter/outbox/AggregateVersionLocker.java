package com.datasync.starter.outbox;

import com.datasync.common.support.Batches;
import com.datasync.starter.entity.AggregateVersion;
import com.datasync.starter.mapper.AggregateVersionMapper;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;

/**
 * 事务内同聚合版本占位、加锁与递增。按主键升序去重并分批 IN，避免并发事务交叉锁导致死锁。
 *
 * <p>调用方必须处于业务事务中；Mapper 接口本身只保留 SQL 签名。</p>
 *
 * @author yuan686
 */
public class AggregateVersionLocker {

    private final AggregateVersionMapper mapper;

    public AggregateVersionLocker(AggregateVersionMapper mapper) {
        this.mapper = mapper;
    }

    /**
     * 按主键升序占位并 FOR UPDATE，再递增。调用方必须处于业务事务中。
     *
     * @param domain       数据域
     * @param aggregateIds 聚合主键
     * @param idGenerator  版本行主键发号器
     * @param chunkSize    单批 IN 主键上限
     */
    public void lockVersions(String domain, Collection<Long> aggregateIds, LongSupplier idGenerator, int chunkSize) {
        Batches.forEachChunk(Batches.sortedDistinct(aggregateIds), chunkSize, chunk -> {
            List<AggregateVersion> rows = new ArrayList<>(chunk.size());
            for (Long aggregateId : chunk) {
                AggregateVersion row = new AggregateVersion();
                row.setId(idGenerator.getAsLong());
                row.setDomain(domain);
                row.setAggregateId(aggregateId);
                rows.add(row);
            }
            mapper.ensureRows(domain, rows);
            mapper.lockRows(domain, chunk);
        });
    }

    /**
     * 批量版本递增：先按主键升序加锁，再 +1。调用方须已处于业务事务。
     *
     * @param domain       数据域
     * @param aggregateIds 聚合主键
     * @param idGenerator  版本行主键发号器
     * @param chunkSize    单批 IN 主键上限
     * @return 聚合主键到递增后版本的映射
     */
    public Map<Long, Long> incrementAndGetBatch(String domain, Collection<Long> aggregateIds,
                                                LongSupplier idGenerator, int chunkSize) {
        lockVersions(domain, aggregateIds, idGenerator, chunkSize);
        Map<Long, Long> versions = new HashMap<>();
        Batches.forEachChunk(Batches.sortedDistinct(aggregateIds), chunkSize, chunk -> {
            mapper.incrementVersions(domain, chunk);
            for (AggregateVersion current : mapper.currentVersions(domain, chunk)) {
                versions.put(current.getAggregateId(), current.getVersion());
            }
        });
        return versions;
    }
}
