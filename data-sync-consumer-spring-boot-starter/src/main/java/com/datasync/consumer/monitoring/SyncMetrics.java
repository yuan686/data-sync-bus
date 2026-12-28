package com.datasync.consumer.monitoring;

import com.datasync.consumer.change.Change;

import java.util.List;

/**
 * 同步过程计数回调。没有 Micrometer 时使用 {@link #NOOP}。
 *
 * @author yuan686
 */
public interface SyncMetrics {

    SyncMetrics NOOP = new SyncMetrics() {
        @Override
        public void onWritten(List<? extends Change<?>> changes) {
        }
    };

    void onWritten(List<? extends Change<?>> changes);

    /** 一次处理失败后仍保有重试预算。 */
    default void onRetry(int failedAttempts, long backoffMs) {
    }

    /** 重试预算耗尽，分区暂停。 */
    default void onSuspended(int failedAttempts) {
    }
}
