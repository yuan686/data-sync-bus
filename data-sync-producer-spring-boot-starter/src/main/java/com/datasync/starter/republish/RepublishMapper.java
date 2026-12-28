package com.datasync.starter.republish;

import com.baomidou.mybatisplus.annotation.InterceptorIgnore;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import com.datasync.starter.entity.RepublishBatch;
import org.apache.ibatis.annotations.Mapper;
import org.apache.ibatis.annotations.Param;

import java.time.LocalDateTime;

/**
 * bus_republish_batch 映射。游标推进与 written_count 累加在同一 UPDATE，避免字符串拼接 SQL。
 *
 * @author yuan686
 */
@Mapper
@InterceptorIgnore(tenantLine = "true")
public interface RepublishMapper extends BaseMapper<RepublishBatch> {

    int advance(@Param("id") long id, @Param("tenantId") Long tenantId, @Param("scopeId") Long scopeId,
                @Param("aggregateId") Long aggregateId, @Param("written") int written,
                @Param("startedTime") LocalDateTime startedTime, @Param("now") LocalDateTime now);

    int markStatus(@Param("id") long id, @Param("status") int status, @Param("time") LocalDateTime time);

    int recordFailure(@Param("id") long id, @Param("failCount") int failCount, @Param("error") String error,
                      @Param("status") Integer status);

    int pauseRunning(@Param("domain") String domain, @Param("exceptId") long exceptId,
                     @Param("now") LocalDateTime now);

    /** 按「手动优先、同类按创建先后」挑选下一条可执行批次；窗口外只取不限夜间的批次。 */
    RepublishBatch selectNext(@Param("domain") String domain, @Param("inWindow") boolean inWindow);
}
