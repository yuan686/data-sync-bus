package com.datasync.starter.mapper;

import com.baomidou.mybatisplus.annotation.InterceptorIgnore;
import com.datasync.starter.entity.AggregateVersion;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.util.Collection;
import java.util.List;

/**
 * bus_aggregate_version：事务内同聚合版本递增。占位与递增均按主键去重升序分批，见 {@code AggregateVersionLocker}。
 *
 * @author yuan686
 */
@Mapper
@InterceptorIgnore(tenantLine = "true")
public interface AggregateVersionMapper {

    int batchUpsert(@Param("domain") String domain, @Param("rows") Collection<AggregateVersion> rows);

    int ensureRows(@Param("domain") String domain, @Param("rows") Collection<AggregateVersion> rows);

    List<AggregateVersion> currentVersions(@Param("domain") String domain,
                                           @Param("aggregateIds") Collection<Long> aggregateIds);
}
