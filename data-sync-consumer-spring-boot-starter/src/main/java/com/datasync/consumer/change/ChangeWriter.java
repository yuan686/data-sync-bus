package com.datasync.consumer.change;

import com.datasync.consumer.mirror.JdbcChangeWriter;

import java.util.List;

/**
 * 把一批变更写入下游表。必须同步写完再返回，失败直接抛异常，禁止吞异常或异步写。
 *
 * <p>写入按 aggregate_version 版本条件幂等（由 {@link JdbcChangeWriter} 保证）；
 * 删除只置 is_deleted=1，不物理删除。
 * 消费线程没有登录上下文，租户一律用变更里的 tenantId。</p>
 *
 * @param <C> 变更
 *
 * @author yuan686
 */
public interface ChangeWriter<C extends Change<?>> {

    /** @param changes 按分区内顺序排列的一批变更 */
    void upsertBatch(List<C> changes);
}
