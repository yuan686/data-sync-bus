package com.datasync.starter.domain;

import org.apache.ibatis.annotations.Param;

import java.util.Collection;
import java.util.List;

/**
 * 租户级数据域的读取端口。业务的 MyBatis Mapper 直接继承本接口，只写四条查询。
 * 回填线程没有登录上下文，启用租户插件时 Mapper 需标注 {@code @InterceptorIgnore(tenantLine = "true")}。
 *
 * @param <P> 整行内容
 */
public interface TenantSnapshotReader<P> {

    /** 按主键读当前整行，含已逻辑删除的行；查不到的不返回。 */
    List<P> selectSnapshots(@Param("ids") Collection<Long> ids);

    /** @return 大于 afterTenantId 的最小租户，afterTenantId 为空时从头开始，没有则为空 */
    Long selectNextTenant(@Param("afterTenantId") Long afterTenantId);

    /** @return 该租户内大于 afterId 的一页主键，升序；afterId 为空时从头开始 */
    List<Long> selectIdPage(@Param("tenantId") Long tenantId, @Param("afterId") Long afterId,
                            @Param("limit") int limit);

    /** @return 行数，tenantId 为空时统计全部租户 */
    long countRows(@Param("tenantId") Long tenantId);
}
