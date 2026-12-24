package com.datasync.starter.republish;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.conditions.query.LambdaQueryWrapper;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.entity.RepublishBatch;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.support.SnowflakeIdGenerator;
import org.apache.ibatis.builder.MapperBuilderAssistant;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;

import java.time.LocalTime;
import java.time.ZoneId;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 验证 BackfillExecutor 的行为。
 * @author yuan686
 */
class BackfillExecutorTest {

    private final RepublishMapper mapper = mock(RepublishMapper.class);
    private final BackfillPageWriter pageWriter = mock(BackfillPageWriter.class);
    private final DataDomain<?> dataDomain = mock(DataDomain.class);
    private final RedissonClient redisson = mock(RedissonClient.class);

    @BeforeAll
    static void initTableInfo() {
        TableInfoHelper.initTableInfo(new MapperBuilderAssistant(new MybatisConfiguration(), ""), RepublishBatch.class);
    }

    @BeforeEach
    void grantLock() {
        RLock lock = mock(RLock.class);
        when(lock.tryLock()).thenReturn(true);
        when(redisson.getLock(anyString())).thenReturn(lock);
    }

    @Test
    void runsBatchWithoutNightLimitOutsideWindow() {
        RepublishBatch batch = new RepublishBatch();
        batch.setId(1L);
        when(mapper.selectOne(any())).thenReturn(batch).thenReturn(null);
        when(pageWriter.writePage(any(), any(), anyInt(), any()))
                .thenReturn(new BackfillPageWriter.PageResult(0, true));

        executorOutsideWindow().tick();

        verify(pageWriter).writePage(eq(batch), any(), anyInt(), any());
    }

    @Test
    void onlyPicksBatchesWithoutNightLimitOutsideWindow() {
        executorOutsideWindow().tick();

        @SuppressWarnings("unchecked")
        ArgumentCaptor<LambdaQueryWrapper<RepublishBatch>> query = ArgumentCaptor.forClass(LambdaQueryWrapper.class);
        verify(mapper, atLeastOnce()).selectOne(query.capture());
        assertTrue(query.getAllValues().stream().allMatch(q -> q.getSqlSegment().contains("night_only")));
        verify(pageWriter, never()).writePage(any(), any(), anyInt(), any());
    }

    private BackfillExecutor executorOutsideWindow() {
        SyncProperties properties = new SyncProperties();
        properties.setDomain("property");
        LocalTime now = LocalTime.now(ZoneId.of(properties.getRepublish().getZone()));
        properties.getRepublish().setWindowStart(now.plusHours(2));
        properties.getRepublish().setWindowEnd(now.plusHours(3));
        return new BackfillExecutor(properties, redisson, mapper, dataDomain, mock(OutboxStore.class), pageWriter,
                mock(RealtimeOverrideTracker.class), mock(SnowflakeIdGenerator.class));
    }
}
