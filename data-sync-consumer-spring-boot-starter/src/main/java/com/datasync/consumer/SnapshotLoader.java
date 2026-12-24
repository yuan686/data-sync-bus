package com.datasync.consumer;

import com.datasync.common.DomainKey;

import java.util.Collection;
import java.util.Map;

/**
 * ID 模式按域回查整行。starter 不发起跨服务 HTTP；允许本地库、同库只读或接入方自备实现。
 * 查不到的主键不出现在返回 map 中。失败必须抛错，不得返回空 map 假装成功。
 *
 * @param <P> 整行内容
 */
public interface SnapshotLoader<P> {

    DomainKey<P> domain();

    /**
     * 批量加载当前整行，含已逻辑删除但仍需同步的行。IN 由调用方按上限切分。
     *
     * @param ids 聚合主键
     * @return 主键到整行；缺行不放入 map
     */
    Map<Long, P> load(Collection<Long> ids);
}
