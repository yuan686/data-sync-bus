package com.datasync.starter.republish;

import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.entity.RepublishBatch;
import com.datasync.starter.outbox.OutboxWriter;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.time.LocalDateTime;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * 验证 BackfillPageWriter 的空范围游标保护：达到步数上限时落当前范围并暂停，不跳过剩余范围或租户。
 *
 * @author yuan686
 */
class BackfillPageWriterTest {

    @Test
    void scheduledBatchPausesAtCurrentScopeInsteadOfSkippingRemainingScopes() {
        OutboxWriter outboxWriter = mock(OutboxWriter.class);
        RepublishMapper batchMapper = mock(RepublishMapper.class);
        RealtimeOverrideTracker overrides = mock(RealtimeOverrideTracker.class);
        @SuppressWarnings("unchecked")
        DataDomain<Object> dataDomain = mock(DataDomain.class);
        SyncProperties properties = new SyncProperties();
        properties.setDomain("property");
        BackfillPageWriter writer = new BackfillPageWriter(outboxWriter, batchMapper, overrides, properties);

        RepublishBatch batch = new RepublishBatch();
        batch.setId(9L);
        batch.setTriggerType(RepublishBatch.TRIGGER_SCHEDULED);
        batch.setCursorTenantId(1L);

        when(dataDomain.nextScope(eq(1L), any(), any())).thenAnswer(invocation -> {
            Long after = invocation.getArgument(1);
            long next = after == null ? 1L : after + 1;
            return next <= BackfillPageWriter.MAX_EMPTY_STEPS ? next : null;
        });
        when(dataDomain.pageIds(eq(1L), anyLong(), isNull(), anyInt())).thenReturn(List.of());

        BackfillPageWriter.PageResult result = writer.writePage(batch, dataDomain, 10, null);

        assertFalse(result.finished());
        assertEquals(0, result.written());
        ArgumentCaptor<LocalDateTime> time = ArgumentCaptor.forClass(LocalDateTime.class);
        verify(batchMapper).advance(eq(9L), eq(1L), eq((long) BackfillPageWriter.MAX_EMPTY_STEPS),
                isNull(), eq(0), time.capture(), time.capture());
        verify(batchMapper).markStatus(eq(9L), eq(BatchStatus.PAUSED.code()), any(LocalDateTime.class));
    }
}
