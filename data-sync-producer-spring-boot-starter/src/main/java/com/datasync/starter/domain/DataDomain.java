package com.datasync.starter.domain;

import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * 数据域接入点。每个开启投递的域必须提供一个实现。
 *
 * <p>职责：① 全量回填时按「租户 → 范围 → 主键」三级游标分页；
 * ② 按主键读取整行快照，PAYLOAD 回填、ChangePublisher 与 ID 模式提交后回查共用。
 * ID 模式实时发布与回填只登记主键，完整快照在投递前由 starter 调用本方法读取。
 * 租户级数据域可继承 {@link TenantDataDomain}。</p>
 *
 * @param <P> 整行内容快照
 */
public interface DataDomain<P> {

    /** @return 数据域，必须与 {@code bus.domain} 一致 */
    String domain();

    /** 读取当前整行快照，含已逻辑删除的行；查不到的主键不返回。PAYLOAD 在业务事务内调用，ID 模式在提交后由 relay 调用。须同数据源、无远程调用。 */
    Map<Long, P> loadSnapshot(Collection<Long> ids);

    /** @return 大于 afterTenantId 的最小租户，为空表示遍历结束 */
    Long nextTenant(Long afterTenantId);

    /**
     * @param tenantId    当前租户
     * @param afterScopeId 上一个范围
     * @param scopeIds    范围限定，为空表示全部
     * @return 下一个范围，为空表示该租户遍历结束
     */
    Long nextScope(Long tenantId, Long afterScopeId, Collection<Long> scopeIds);

    /** @return 范围内按主键升序的一页主键 */
    List<Long> pageIds(Long tenantId, Long scopeId, Long afterId, int limit);

    /** @return 预计行数，仅用于进度展示（建批时估算，非实时精确值） */
    long count(Long tenantId, Collection<Long> scopeIds);
}
