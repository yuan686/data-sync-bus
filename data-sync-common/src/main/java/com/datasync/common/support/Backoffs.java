package com.datasync.common.support;

/**
 * 指数退避共用计算：{@code min(base * 2^(attempts-1), max)}，带上限与溢出保护。
 *
 * @author yuan686
 */
public final class Backoffs {

    private Backoffs() {
    }

    /**
     * @param baseMs   基础等待毫秒，小于等于 0 时直接返回 0
     * @param maxMs    最大等待毫秒
     * @param attempts 已失败次数（≥1）
     * @return 下次尝试前等待毫秒
     */
    public static long exponentialMs(long baseMs, long maxMs, int attempts) {
        if (baseMs <= 0) {
            return 0;
        }
        int exponent = Math.max(0, Math.min(attempts - 1, 30));
        long raw;
        try {
            raw = Math.min(Math.multiplyExact(baseMs, 1L << exponent), maxMs);
        } catch (ArithmeticException overflow) {
            raw = maxMs;
        }
        return Math.max(0, raw);
    }
}
