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
 * 事务内同聚合版本占位与递增。按主键升序去重并分批写入，INSERT ... ON DUPLICATE KEY UPDATE
 * 自带行写锁且按主键顺序加锁，避免并发事务交叉加锁。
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
     * 按主键升序占位并持有行写锁，不递增版本。调用方必须处于业务事务中。
     *
     * @param domain       数据域
     * @param aggregateIds 聚合主键
     * @param idGenerator  版本行主键发号器
     * @param chunkSize    单批 IN 主键上限
     */
    public void lockVersions(String domain, Collection<Long> aggregateIds, LongSupplier idGenerator, int chunkSize) {
        Batches.forEachChunk(Batches.sortedDistinct(aggregateIds), chunkSize, chunk -> {
            List<AggregateVersion> rows = rows(domain, chunk, idGenerator);
            mapper.ensureRows(domain, rows);
        });
    }

    /**
     * 单语句占位并递增（不存在插入 1，已存在 version+1），再批量取回新版本。调用方须已处于业务事务。
     *
     * @param domain       数据域
     * @param aggregateIds 聚合主键
     * @param idGenerator  版本行主键发号器
     * @param chunkSize    单批 IN 主键上限
     * @return 聚合主键到递增后版本的映射
     */
    public Map<Long, Long> incrementAndGetBatch(String domain, Collection<Long> aggregateIds,
                                                LongSupplier idGenerator, int chunkSize) {
        Map<Long, Long> versions = new HashMap<>();
        Batches.forEachChunk(Batches.sortedDistinct(aggregateIds), chunkSize, chunk -> {
            mapper.batchUpsert(domain, rows(domain, chunk, idGenerator));
            for (AggregateVersion current : mapper.currentVersions(domain, chunk)) {
                versions.put(current.getAggregateId(), current.getVersion());
            }
        });
        return versions;
    }

    private static List<AggregateVersion> rows(String domain, Collection<Long> aggregateIds,
                                               LongSupplier idGenerator) {
        List<AggregateVersion> rows = new ArrayList<>(aggregateIds.size());
        for (Long aggregateId : aggregateIds) {
            AggregateVersion row = new AggregateVersion();
            row.setId(idGenerator.getAsLong());
            row.setDomain(domain);
            row.setAggregateId(aggregateId);
            rows.add(row);
        }
        return rows;
    }
}
