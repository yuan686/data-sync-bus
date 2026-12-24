package com.datasync.starter.support;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 内置雪花 ID 生成器，由本库独立定义。
 *
 * <p>位布局与原发号服务保持一致：时间戳左移 23 位，低位留给机器号与序列号。
 * 清理任务据此从时间反推 ID 下界，因此这个布局不能随意改动。</p>
 *
 * <p>本实现仅供独立运行或测试使用。接入方若已有发号服务，注册同名 Bean 即可覆盖
 * （配置类上是 {@code @ConditionalOnMissingBean}）。</p>
 */
public class SnowflakeIdGenerator {

    /** 与发号服务一致的时间起点，也是清理任务计算 ID 下界的基准。 */
    public static final long TWEPOCH = 1514736000000L;

    /** 时间戳左移位数。 */
    public static final int TIME_SHIFT = 23;

    private static final long SEQUENCE_MASK = (1L << 12) - 1;
    private static final long WORKER_ID_MASK = (1L << 11) - 1;

    private final long workerId;

    private final AtomicLong sequence = new AtomicLong();

    private volatile long lastTimestamp = -1L;

    /** 默认按进程随机分配机器号，避免多实例共用 workerId=0 必然产生主键冲突；生产应显式配置唯一 worker-id。 */
    public SnowflakeIdGenerator() {
        this(UUID.randomUUID().hashCode() & WORKER_ID_MASK);
    }

    public SnowflakeIdGenerator(long workerId) {
        this.workerId = workerId & WORKER_ID_MASK;
    }

    /**
     * @return 下一个全局递增的雪花 ID
     */
    public synchronized long nextId() {
        long now = System.currentTimeMillis();
        if (now < lastTimestamp) {
            throw new IllegalStateException("系统时钟回退，拒绝生成 ID");
        }
        long seq;
        if (now == lastTimestamp) {
            seq = sequence.incrementAndGet() & SEQUENCE_MASK;
            if (seq == 0) {
                while (now <= lastTimestamp) {
                    now = System.currentTimeMillis();
                }
            }
        } else {
            seq = 0;
        }
        sequence.set(seq);
        lastTimestamp = now;
        return ((now - TWEPOCH) << TIME_SHIFT) | (workerId << 12) | seq;
    }
}
