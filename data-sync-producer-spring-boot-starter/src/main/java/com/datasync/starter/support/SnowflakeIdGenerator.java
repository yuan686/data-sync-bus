package com.datasync.starter.support;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 内置雪花 ID 生成器，由本库独立定义。
 *
 * <p>位布局：时间戳左移 23 位，低 11 位为机器号，再低 12 位为序列号。
 * 清理与死信重建依赖该布局，因此自定义发号器必须保持时间戳左移 23 位。</p>
 *
 * <p>接入方若已有发号服务，注册 {@link SnowflakeIdGenerator} Bean 即可覆盖默认实现。
 * 多实例部署时应为每个实例配置唯一 {@code bus.publisher.worker-id}（0~2047）。</p>
 *
 * @author yuan686
 */
public class SnowflakeIdGenerator {

    /** 与发号服务一致的时间起点，也是清理任务计算 ID 下界的基准。 */
    public static final long TWEPOCH = 1514736000000L;

    /** 时间戳左移位数。 */
    public static final int TIME_SHIFT = 23;
    /** 机器号占用位数。 */
    public static final int WORKER_ID_BITS = 11;
    /** 机器号上限，含该值。 */
    public static final int MAX_WORKER_ID = (1 << WORKER_ID_BITS) - 1;

    private static final int SEQUENCE_SHIFT = 12;
    private static final long SEQUENCE_MASK = (1L << SEQUENCE_SHIFT) - 1;
    private static final long WORKER_ID_MASK = MAX_WORKER_ID;
    /** 同一毫秒序列号耗尽时等待时钟前进的最大次数，避免时钟异常导致无限等待。 */
    private static final int MAX_CLOCK_WAIT_ATTEMPTS = 1000;

    private final long workerId;

    private final AtomicLong sequence = new AtomicLong();

    private volatile long lastTimestamp = -1L;

    /**
     * 默认按进程随机分配机器号，避免多实例共用 {@code workerId=0} 产生主键冲突。
     * 生产环境应显式配置唯一 {@code worker-id}。
     */
    public SnowflakeIdGenerator() {
        this(UUID.randomUUID().hashCode() & WORKER_ID_MASK);
    }

    /**
     * @param workerId 机器号，只使用低 11 位
     */
    public SnowflakeIdGenerator(long workerId) {
        this.workerId = workerId & WORKER_ID_MASK;
    }

    /**
     * @return 下一个雪花 ID
     * @throws IllegalStateException 系统时钟回退或停滞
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
                int attempts = 0;
                while (now <= lastTimestamp) {
                    if (++attempts >= MAX_CLOCK_WAIT_ATTEMPTS) {
                        throw new IllegalStateException("系统时钟停滞，无法生成新的雪花序列号");
                    }
                    now = System.currentTimeMillis();
                }
            }
        } else {
            seq = 0;
        }
        sequence.set(seq);
        lastTimestamp = now;
        return ((now - TWEPOCH) << TIME_SHIFT) | (workerId << SEQUENCE_SHIFT) | seq;
    }
}
