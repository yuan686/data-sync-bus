package com.datasync.starter.republish;

import com.datasync.common.republish.RepublishQuery;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.entity.RepublishBatch;
import com.datasync.starter.support.BusinessException;
import com.datasync.starter.support.NotFoundException;
import com.datasync.starter.support.SnowflakeIdGenerator;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 验证 RepublishService 的行为。
 * @author yuan686
 */
class RepublishServiceTest {

    private final RepublishMapper mapper = mock(RepublishMapper.class);
    private final DataDomain<Object> dataDomain = mock(DataDomain.class);
    private final SnowflakeIdGenerator ids = mock(SnowflakeIdGenerator.class);
    private final RepublishService service = new RepublishService(mapper, dataDomain, ids, "property");

    @Test
    void rejectsMissingTenantWithDsy002() {
        BusinessException error = assertThrows(BusinessException.class,
                () -> service.get(null, query(500L, "property")));
        assertTrue(error.getMessage().contains("租户 ID 不能为空"));
    }

    @Test
    void rejectsWrongDomainWithDsy003() {
        BusinessException error = assertThrows(BusinessException.class,
                () -> service.get(1L, query(500L, "other")));
        assertTrue(error.getMessage().contains("数据域未配置"));
    }

    @Test
    void rejectsCrossTenantManualBatch() {
        RepublishBatch batch = batch(99L, 99L);
        when(mapper.selectById(500L)).thenReturn(batch);
        assertThrows(NotFoundException.class, () -> service.get(1L, query(500L, null)));
    }

    @Test
    void scheduledBatchIsQueryableByAnyTenantInDomain() {
        RepublishBatch batch = batch(null, null);
        when(mapper.selectById(500L)).thenReturn(batch);
        assertEquals(500L, service.get(1L, query(500L, null)).getBatchId());
        assertEquals(500L, service.get(999L, query(500L, "property")).getBatchId());
    }

    private static RepublishQuery query(long batchId, String domain) {
        RepublishQuery query = new RepublishQuery();
        query.setBatchId(batchId);
        query.setDomain(domain);
        return query;
    }

    private static RepublishBatch batch(Long tenantId, Long manualTenant) {
        RepublishBatch batch = new RepublishBatch();
        batch.setId(500L);
        batch.setDomain("property");
        batch.setTenantId(tenantId);
        batch.setTriggerType(manualTenant == null
                ? RepublishBatch.TRIGGER_SCHEDULED : RepublishBatch.TRIGGER_MANUAL);
        batch.setStatus(BatchStatus.DONE.code());
        return batch;
    }
}
