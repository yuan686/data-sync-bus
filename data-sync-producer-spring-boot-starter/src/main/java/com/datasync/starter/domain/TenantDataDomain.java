package com.datasync.starter.domain;

import com.datasync.common.DomainKey;
import com.datasync.starter.support.BusinessException;

import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * 租户级数据域基类：回填按租户分页，范围就是租户自身，不再细分。
 *
 * <p>业务提供 {@link TenantSnapshotReader} 的四条查询即可。传入非空 {@code scopeIds} 会在
 * {@link #count} 阶段拒绝，避免指定了范围却重发整个租户。</p>
 *
 * @param <P> 整行内容
 *
 * @author yuan686
 */
public abstract class TenantDataDomain<P> implements DataDomain<P> {

    /** 单条 IN 上限，与发布分批一致。 */
    static final int SNAPSHOT_CHUNK = 500;

    private final DomainKey<P> key;
    private final TenantSnapshotReader<P> reader;
    private final Function<P, Long> idOf;

    protected TenantDataDomain(DomainKey<P> key, TenantSnapshotReader<P> reader, Function<P, Long> idOf) {
        this.key = key;
        this.reader = reader;
        this.idOf = idOf;
    }

    @Override
    public String domain() {
        return key.name();
    }

    @Override
    public Map<Long, P> loadSnapshot(Collection<Long> ids) {
        if (ids == null || ids.isEmpty()) {
            return Map.of();
        }
        List<Long> ordered = ids.stream().distinct().toList();
        Map<Long, P> loaded = new LinkedHashMap<>();
        for (int from = 0; from < ordered.size(); from += SNAPSHOT_CHUNK) {
            List<Long> chunk = ordered.subList(from, Math.min(from + SNAPSHOT_CHUNK, ordered.size()));
            for (P row : reader.selectSnapshots(chunk)) {
                loaded.put(idOf.apply(row), row);
            }
        }
        return loaded;
    }

    @Override
    public Long nextTenant(Long afterTenantId) {
        return reader.selectNextTenant(afterTenantId);
    }

    @Override
    public Long nextScope(Long tenantId, Long afterScopeId, Collection<Long> scopeIds) {
        return afterScopeId == null ? tenantId : null;
    }

    @Override
    public List<Long> pageIds(Long tenantId, Long scopeId, Long afterId, int limit) {
        return reader.selectIdPage(tenantId, afterId, limit);
    }

    /** 建批时会先调用本方法，在这里拒绝范围限定，避免指定了范围却重发整个租户。 */
    @Override
    public long count(Long tenantId, Collection<Long> scopeIds) {
        if (scopeIds != null && !scopeIds.isEmpty()) {
            throw new BusinessException("数据域 " + key.name() + " 按租户下发，不支持 scopeIds");
        }
        return reader.countRows(tenantId);
    }
}
