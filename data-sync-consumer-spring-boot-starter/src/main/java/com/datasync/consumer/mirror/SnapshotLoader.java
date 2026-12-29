package com.datasync.consumer.mirror;

import com.datasync.common.domain.DomainKey;

import java.util.Collection;
import java.util.Map;

/**
 * 消费端 ID 模式按域回查整行。
 *
 * <p>当前生产端 starter 在投递 Kafka 前已经回查完整快照，消费端保持默认 PAYLOAD，
 * 接入时不必实现本接口。仅当某域把 {@code data-sync.consumer.domains.{domain}.payload-mode}
 * 设为 {@code ID}，并且消息 {@code schemaVersion=3} 时，starter 才会要求提供本接口。</p>
 *
 * <p>starter 不发起跨服务 HTTP；允许本地库、同库只读或接入方自备实现。
 * 查不到的主键不出现在返回 map 中。失败必须抛错，不得返回空 map 假装成功。</p>
 *
 * @param <P> 整行内容
 *
 * @author yuan686
 */
public interface SnapshotLoader<P> {

    /**
     * @return 本加载器负责的数据域
     */
    DomainKey<P> domain();

    /**
     * 批量加载当前整行，含已逻辑删除但仍需同步的行。IN 由调用方按上限切分。
     *
     * @param ids 聚合主键
     * @return 主键到整行；缺行不放入 map
     */
    Map<Long, P> load(Collection<Long> ids);
}
