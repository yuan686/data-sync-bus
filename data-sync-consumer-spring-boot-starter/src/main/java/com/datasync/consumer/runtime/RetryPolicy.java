package com.datasync.consumer.runtime;

import com.datasync.common.support.Backoffs;

import java.time.Duration;

/**
 * 消费重试预算。尝试次数和单次等待上限是两个独立参数。
 *
 * @param maxAttempts 单条记录最多尝试次数，包含首次尝试
 * @param maxBackoff 单次退避上限
 */
public record RetryPolicy(int maxAttempts, Duration maxBackoff) {

    private static final long BASE_BACKOFF_MS = 1000L;

    public RetryPolicy {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts 必须大于等于 1");
        }
        if (maxBackoff == null || maxBackoff.isNegative()) {
            throw new IllegalArgumentException("maxBackoff 不能为空或负数");
        }
    }

    /**
     * 第 {@code failedAttempts} 次尝试失败后是否还能继续。
     *
     * @param failedAttempts 已失败的尝试次数
     * @return 尚有尝试预算时为 {@code true}
     */
    public boolean canRetry(int failedAttempts) {
        return failedAttempts < maxAttempts;
    }

    /**
     * 计算下一次尝试前的等待时间。退避达到上限只会封顶等待，不会导致提前放弃。
     *
     * @param failedAttempts 已失败的尝试次数
     * @return 等待毫秒数
     */
    public long backoffMs(int failedAttempts) {
        return Backoffs.exponentialMs(BASE_BACKOFF_MS, maxBackoff.toMillis(), failedAttempts);
    }
}
