package com.datasync.starter.republish;

import com.datasync.common.envelope.EnvelopeCodec;
import com.datasync.common.support.Batches;
import com.datasync.common.support.BusConstants;
import com.fasterxml.jackson.core.type.TypeReference;
import com.datasync.common.republish.RepublishBatchView;
import com.datasync.common.republish.RepublishQuery;
import com.datasync.common.republish.RepublishRequest;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.entity.RepublishBatch;
import com.datasync.starter.support.BusinessException;
import com.datasync.starter.support.BusinessValidations;
import com.datasync.starter.support.NotFoundException;
import com.datasync.starter.support.SnowflakeIdGenerator;
import org.springframework.util.StringUtils;

import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/**
 * 创建手动重发批次并查询进度。HTTP 路径由接入业务定义。
 *
 * <p>租户由接入服务从登录上下文取得后传入，不接受客户端传入。
 * {@code createManual} 立即建 {@code WAITING} 批次并同步估算 {@code totalCount}，该值只用于进度展示。
 * {@code nightOnly} 为 true 的批次只在 {@code bus.republish.window-start ~ window-end} 内执行。</p>
 *
 * @author yuan686
 */
public class RepublishService {

    private static final String BATCH_NOT_FOUND = "重发批次不存在或不属于当前租户";

    private final RepublishMapper batchMapper;
    private final DataDomain<?> dataDomain;
    private final SnowflakeIdGenerator ids;
    private final String domain;
    private final ZoneId zone;

    /**
     * 时区使用系统默认值。
     */
    public RepublishService(RepublishMapper batchMapper, DataDomain<?> dataDomain, SnowflakeIdGenerator ids,
                            String domain) {
        this(batchMapper, dataDomain, ids, domain, ZoneId.systemDefault());
    }

    /**
     * @param batchMapper 批次回写
     * @param dataDomain  建批时估算行数
     * @param ids         批次主键发号
     * @param domain      本服务所属数据域
     * @param zone        批次时间使用的时区
     */
    public RepublishService(RepublishMapper batchMapper, DataDomain<?> dataDomain, SnowflakeIdGenerator ids,
                            String domain, ZoneId zone) {
        this.batchMapper = batchMapper;
        this.dataDomain = dataDomain;
        this.ids = ids;
        this.domain = domain;
        this.zone = zone;
    }

    /**
     * 为指定租户创建手动重发批次。
     *
     * @param tenantId 登录上下文中的租户 ID，不能为空
     * @param request  范围、夜间窗口与数据域；不能为空
     * @return 新建批次的进度视图
     * @throws BusinessException 租户为空、请求为空、数据域不匹配、范围超过 500 个，
     *                           或租户级数据域传入了非空 {@code scopeIds}
     */
    public RepublishBatchView createManual(Long tenantId, RepublishRequest request) {
        BusinessValidations.requireNotNull(tenantId, "租户 ID 不能为空，请从登录上下文获取后再发起重发");
        BusinessValidations.requireNotNull(request, "建批请求不能为空");
        requireMatchingDomain(request.getDomain());
        List<Long> scopeIds = request.getScopeIds() == null ? List.of()
                : Batches.sortedDistinct(request.getScopeIds().stream().filter(Objects::nonNull).toList());
        if (scopeIds.size() > BusConstants.MAX_SCOPE_IDS) {
            throw new BusinessException("范围主键最多 " + BusConstants.MAX_SCOPE_IDS + " 个，请缩小范围后重试");
        }
        RepublishBatch batch = new RepublishBatch();
        batch.setId(ids.nextId());
        batch.setDomain(domain);
        batch.setTriggerType(RepublishBatch.TRIGGER_MANUAL);
        batch.setTenantId(tenantId);
        batch.setScopeIds(scopeIds.isEmpty() ? null : toJson(scopeIds));
        batch.setSnapshotId(UUID.randomUUID().toString());
        batch.setWatermarkStart(LocalDateTime.now(zone));
        batch.setNightOnly(Boolean.FALSE.equals(request.getNightOnly())
                ? RepublishBatch.NIGHT_ONLY_FALSE : RepublishBatch.NIGHT_ONLY_TRUE);
        batch.setStatus(BatchStatus.WAITING.code());
        batch.setTotalCount(dataDomain.count(tenantId, scopeIds));
        batch.setWrittenCount(0L);
        batch.setFailCount(0);
        batchMapper.insert(batch);
        return toView(batchMapper.selectById(batch.getId()));
    }

    /**
     * 查询指定租户下的重发批次进度。批次不存在或不属于该租户时按不存在处理。
     *
     * @param tenantId 登录上下文中的租户 ID，不能为空
     * @param query    批次主键与可选数据域
     * @return 批次进度视图
     * @throws BusinessException 租户为空、查询为空或批次 ID 为空、数据域不匹配
     * @throws NotFoundException 批次不存在或不属于当前租户
     */
    public RepublishBatchView get(Long tenantId, RepublishQuery query) {
        BusinessValidations.requireNotNull(tenantId, "租户 ID 不能为空，请从登录上下文获取后再查询批次");
        BusinessValidations.requireNotNull(query, "批次 ID 不能为空");
        BusinessValidations.requireNotNull(query.getBatchId(), "批次 ID 不能为空");
        requireMatchingDomain(query.getDomain());
        RepublishBatch batch = batchMapper.selectById(query.getBatchId());
        if (batch == null || !domain.equals(batch.getDomain())) {
            throw new NotFoundException(BATCH_NOT_FOUND);
        }
        if (batch.getTenantId() != null && !Objects.equals(tenantId, batch.getTenantId())) {
            throw new NotFoundException(BATCH_NOT_FOUND);
        }
        return toView(batch);
    }

    static RepublishBatchView toView(RepublishBatch batch) {
        RepublishBatchView view = new RepublishBatchView();
        view.setBatchId(batch.getId());
        view.setDomain(batch.getDomain());
        view.setTriggerType(batch.getTriggerType());
        view.setScopeIds(fromJson(batch.getScopeIds()));
        view.setNightOnly(batch.getNightOnly() != null && batch.getNightOnly() == RepublishBatch.NIGHT_ONLY_TRUE);
        view.setStatus(batch.status() == null ? null : batch.status().name());
        view.setTotalCount(batch.getTotalCount());
        view.setWrittenCount(batch.getWrittenCount());
        view.setLastError(batch.getLastError());
        view.setStartedTime(batch.getStartedTime());
        view.setFinishedTime(batch.getFinishedTime());
        view.setCreatedTime(batch.getCreatedTime());
        return view;
    }

    private void requireMatchingDomain(String requested) {
        if (StringUtils.hasText(requested) && !domain.equals(requested.trim())) {
            throw new BusinessException("数据域未配置：" + requested.trim());
        }
    }

    static String toJson(List<Long> scopeIds) {
        try {
            return EnvelopeCodec.writePayload(scopeIds);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(e);
        }
    }

    static List<Long> fromJson(String json) {
        if (json == null || json.isBlank()) {
            return List.of();
        }
        try {
            return EnvelopeCodec.readPayload(json, new TypeReference<List<Long>>() {
            });
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("重发批次范围格式错误", e);
        }
    }
}
