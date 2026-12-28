package com.datasync.starter.mapper;

import com.baomidou.mybatisplus.annotation.InterceptorIgnore;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.datasync.starter.entity.DeadLetter;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.time.LocalDateTime;
import java.util.List;

/**
 * bus_dead_letter 映射，跨租户执行。
 *
 * @author yuan686
 */
@Mapper
@InterceptorIgnore(tenantLine = "true")
public interface DeadLetterMapper extends BaseMapper<DeadLetter> {

    int insert(DeadLetter row);

    int batchInsert(@Param("rows") java.util.Collection<DeadLetter> rows);

    List<DeadLetter> listPending(@Param("domain") String domain, @Param("limit") int limit);

    int markReplayed(@Param("id") long id, @Param("time") LocalDateTime time);

    int logicalDeleteBefore(@Param("domain") String domain, @Param("cutoff") LocalDateTime cutoff,
                            @Param("limit") int limit);
}
