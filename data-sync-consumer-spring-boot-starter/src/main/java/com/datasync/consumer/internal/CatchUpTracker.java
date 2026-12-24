package com.datasync.consumer.internal;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

import java.util.Collection;
import java.util.Map;

/**
 * 追平判断，按整个消费组在 topic 全部分区上的已提交位点计算，与本实例分到哪些分区无关。
 *
 * <p>本仓库业务特定设计，非业界标准；是否依赖由接入业务自行决定。</p>
 *
 * @author yuan686
 */
final class CatchUpTracker {

    private CatchUpTracker() {
    }

    /**
     * 是否需要追平：重建，或消费组在任一分区上没有提交过位点。
     *
     * @param rebuild    是否重建
     * @param partitions topic 全部分区
     * @param committed  消费组已提交位点，没有提交过的分区值为空或不在 map 里
     * @return 需要追平
     */
    static boolean needed(boolean rebuild, Collection<TopicPartition> partitions,
                          Map<TopicPartition, OffsetAndMetadata> committed) {
        if (rebuild) {
            return true;
        }
        for (TopicPartition tp : partitions) {
            if (committed == null || committed.get(tp) == null) {
                return true;
            }
        }
        return false;
    }

    /** topic 被删后重建时，消费组旧位点可能大于当前末尾，不能视为已追平。 */
    static boolean aheadOfEnd(Collection<TopicPartition> partitions,
                              Map<TopicPartition, OffsetAndMetadata> committed,
                              Map<TopicPartition, Long> ends) {
        if (committed == null || ends == null) {
            return false;
        }
        for (TopicPartition tp : partitions) {
            OffsetAndMetadata offset = committed.get(tp);
            Long end = ends.get(tp);
            if (offset != null && end != null && offset.offset() > end) {
                return true;
            }
        }
        return false;
    }

    /**
     * 每个分区已提交位点都到达目标，或目标不大于最早位置（分区为空），即已追平。
     *
     * @param target    启动时记下的末尾位置
     * @param committed 消费组当前已提交位点
     * @param beginning 各分区最早位置
     * @return 已追平
     */
    static boolean reached(Map<TopicPartition, Long> target, Map<TopicPartition, OffsetAndMetadata> committed,
                           Map<TopicPartition, Long> beginning) {
        for (Map.Entry<TopicPartition, Long> entry : target.entrySet()) {
            long end = entry.getValue();
            Long begin = beginning == null ? null : beginning.get(entry.getKey());
            if (begin != null && end <= begin) {
                continue;
            }
            OffsetAndMetadata c = committed == null ? null : committed.get(entry.getKey());
            if (c == null || c.offset() < end) {
                return false;
            }
        }
        return true;
    }
}
