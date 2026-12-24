package com.datasync.consumer.internal;

import com.datasync.consumer.Change;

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
}
