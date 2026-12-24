package com.datasync.starter.domain;

import org.apache.ibatis.annotations.Param;

import java.util.Collection;
import java.util.List;

/**
 * 租户级数据域的读取端口。业务的 MyBatis Mapper 直接继承本接口，只写四条查询。
 *
 * <p>回填线程没有登录上下文。若业务启用了 MyBatis-Plus 租户插件，Mapper 需标注
 * {@code @InterceptorIgnore(tenantLine = "true")}。四条查询必须同数据源、只读、无远程调用。
 * {@link #selectSnapshots} 接收的主键集合由 starter 按 500 分批，Mapper 内部无需再分批。</p>
 *
 * @param <P> 整行内容
 *
 * @author yuan686
 */
public interface TenantSnapshotReader<P> {

    /**
     * 按主键读当前整行，含已逻辑删除的行；查不到的不返回。不要带 {@code is_deleted=0} 过滤。
     *
     * @param ids 聚合主键
     * @return 当前整行
     */
    List<P> selectSnapshots(@Param("ids") Collection<Long> ids);

    /**
     * @param afterTenantId 上一个租户；空表示从头开始
     * @return 大于 {@code afterTenantId} 的最小租户，没有则为空
     */
    Long selectNextTenant(@Param("afterTenantId") Long afterTenantId);

    /**
     * @param tenantId 当前租户
     * @param afterId  上一页最后一个主键；空表示从头开始
     * @param limit    本页最多返回的主键数
     * @return 该租户内大于 {@code afterId} 的一页主键，升序
     */
    List<Long> selectIdPage(@Param("tenantId") Long tenantId, @Param("afterId") Long afterId,
                            @Param("limit") int limit);

    /**
     * @param tenantId 当前租户；空时统计全部租户
     * @return 行数，仅用于进度展示
     */
    long countRows(@Param("tenantId") Long tenantId);
}
