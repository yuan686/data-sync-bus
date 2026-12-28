package com.datasync.starter.delivery;

import com.datasync.common.support.Backoffs;

import java.util.function.DoubleSupplier;

/**
 * 有界指数退避：min(base * 2^(attempts-1), max) ± jitter（参数全部可配置）。
 * 默认 jitter 取 [-1,1) 均匀；测试可注入固定 jitter 源使结果确定。
 *
 * @author yuan686
 */
public class BackoffPolicy {

    private final long baseMs;
    private final long maxMs;
    private final double jitterRatio;
    private final DoubleSupplier jitter;

    public BackoffPolicy(long baseMs, long maxMs, double jitterRatio) {
        this(baseMs, maxMs, jitterRatio,
                () -> java.util.concurrent.ThreadLocalRandom.current().nextDouble() * 2 - 1);
    }

    public BackoffPolicy(long baseMs, long maxMs, double jitterRatio, DoubleSupplier jitter) {
        this.baseMs = Math.max(1, baseMs);
        this.maxMs = Math.max(this.baseMs, maxMs);
        this.jitterRatio = Math.max(0, jitterRatio);
        this.jitter = jitter;
    }

    /** @param attempts 已失败次数（≥1） @return 不得早于下次尝试的毫秒数 */
    public long delayMs(int attempts) {
        long raw = Backoffs.exponentialMs(baseMs, maxMs, attempts);
        long delta = (long) (raw * jitterRatio * jitter.getAsDouble());
        return Math.max(0, raw + delta);
    }
}
