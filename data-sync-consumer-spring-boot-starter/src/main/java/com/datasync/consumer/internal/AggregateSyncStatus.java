package com.datasync.consumer.internal;

import com.datasync.consumer.SyncStatus;

import java.util.Comparator;
import java.util.List;

/**
 * 将同域多个消费者的状态合并为业务侧看到的域状态。
 *
 * <p>任一消费者暂停则域暂停；全部追平才算追平；lag 为当前实例所有消费者之和。
 * 聚合对象只读，写入仍由各消费者自己的状态对象完成。</p>
 */
public final class AggregateSyncStatus extends SyncStatus {

    private final List<SyncStatus> parts;

    public AggregateSyncStatus(List<SyncStatus> parts) {
        if (parts == null || parts.isEmpty()) {
            throw new IllegalArgumentException("至少需要一个消费状态");
        }
        this.parts = List.copyOf(parts);
    }

    @Override
    public boolean isCaughtUp() {
        return parts.stream().allMatch(SyncStatus::isCaughtUp);
    }

    @Override
    public long getLag() {
        long total = 0;
        for (SyncStatus part : parts) {
            long lag = part.getLag();
            if (lag < 0) {
                return -1;
            }
            total += lag;
        }
        return total;
    }

    @Override
    public int getConsecutiveFailures() {
        return parts.stream().mapToInt(SyncStatus::getConsecutiveFailures).max().orElse(0);
    }

    @Override
    public String getLastError() {
        return parts.stream().filter(part -> part.getLastError() != null)
                .max(Comparator.comparingInt((SyncStatus part) -> part.isSuspended() ? 1 : 0)
                        .thenComparingInt(SyncStatus::getConsecutiveFailures))
                .map(SyncStatus::getLastError).orElse(null);
    }

    @Override
    public boolean isSuspended() {
        return parts.stream().anyMatch(SyncStatus::isSuspended);
    }
}
