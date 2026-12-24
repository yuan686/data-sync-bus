package com.datasync.starter.mapper;

import com.baomidou.mybatisplus.annotation.InterceptorIgnore;
import com.datasync.starter.entity.AggregateVersion;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;

/**
 * bus_aggregate_version：事务内同聚合版本递增。加锁前主键必须去重并升序。
 *
 * @author yuan686
 */
@Mapper
@InterceptorIgnore(tenantLine = "true")
public interface AggregateVersionMapper {

    int upsert(@Param("id") long id, @Param("domain") String domain, @Param("aggregateId") long aggregateId);

    Long currentVersion(@Param("domain") String domain, @Param("aggregateId") long aggregateId);

    int batchUpsert(@Param("domain") String domain, @Param("rows") Collection<AggregateVersion> rows);

    int ensureRows(@Param("domain") String domain, @Param("rows") Collection<AggregateVersion> rows);

    List<AggregateVersion> lockRows(@Param("domain") String domain,
                                    @Param("aggregateIds") Collection<Long> aggregateIds);

    int incrementVersions(@Param("domain") String domain, @Param("aggregateIds") Collection<Long> aggregateIds);

    List<AggregateVersion> currentVersions(@Param("domain") String domain,
                                           @Param("aggregateIds") Collection<Long> aggregateIds);

    /** 同一事务内先递增再取回，严格单调；调用方必须处于业务事务中。 */
    default long incrementAndGet(long id, String domain, long aggregateId) {
        upsert(id, domain, aggregateId);
        Long version = currentVersion(domain, aggregateId);
        return version == null ? 0L : version;
    }

    /**
     * 按主键升序占位并 FOR UPDATE，再递增。调用方必须处于业务事务中。
     * IN 按 chunkSize 分批。
     */
    default void lockVersions(String domain, Collection<Long> aggregateIds, LongSupplier idGenerator, int chunkSize) {
        List<Long> ordered = ordered(aggregateIds);
        for (int from = 0; from < ordered.size(); from += chunkSize) {
            List<Long> chunk = ordered.subList(from, Math.min(from + chunkSize, ordered.size()));
            List<AggregateVersion> rows = new ArrayList<>(chunk.size());
            for (Long aggregateId : chunk) {
                AggregateVersion row = new AggregateVersion();
                row.setId(idGenerator.getAsLong());
                row.setDomain(domain);
                row.setAggregateId(aggregateId);
                rows.add(row);
            }
            ensureRows(domain, rows);
            lockRows(domain, chunk);
        }
    }

    /** 批量版本递增：先按主键升序加锁，再 +1。调用方须已处于业务事务。 */
    default Map<Long, Long> incrementAndGetBatch(String domain, Collection<Long> aggregateIds,
                                                 LongSupplier idGenerator, int chunkSize) {
        lockVersions(domain, aggregateIds, idGenerator, chunkSize);
        List<Long> ordered = ordered(aggregateIds);
        Map<Long, Long> versions = new HashMap<>();
        for (int from = 0; from < ordered.size(); from += chunkSize) {
            List<Long> chunk = ordered.subList(from, Math.min(from + chunkSize, ordered.size()));
            incrementVersions(domain, chunk);
            for (AggregateVersion current : currentVersions(domain, chunk)) {
                versions.put(current.getAggregateId(), current.getVersion());
            }
        }
        return versions;
    }

    private static List<Long> ordered(Collection<Long> aggregateIds) {
        return aggregateIds.stream().distinct().sorted().toList();
    }
}
