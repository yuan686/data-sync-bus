package com.datasync.starter.outbox;

/**
 * 投递线程的唤醒信号。同一域的多个分片线程共用一份信号，唤醒时必须叫醒全部等待线程。
 *
 * <p>通知只表示“可能有新行”，不携带分片号。若一次唤醒只叫醒一个线程，
 * 其它分片会空等到 {@code scanIntervalMs}。线程在发送期间错过的唤醒也必须在下次
 * {@link #await(long)} 时立刻返回，否则同聚合连续版本会被拖成按扫描间隔投递。</p>
 *
 * @author yuan686
 */
public class WakeupSignal {

    private long generation;
    private final ThreadLocal<Long> seen = ThreadLocal.withInitial(() -> 0L);

    /** 唤醒全部正在等待的投递线程。 */
    public synchronized void signal() {
        generation++;
        notifyAll();
    }

    /**
     * 等待唤醒或超时。本线程上次返回之后若已经发生过唤醒，立即返回。
     * 超时返回即触发兜底扫描，因此通知丢失也不影响正确性。
     *
     * @param timeoutMs 最长等待，毫秒
     * @throws InterruptedException 线程被中断
     */
    public synchronized void await(long timeoutMs) throws InterruptedException {
        if (generation != seen.get()) {
            seen.set(generation);
            return;
        }
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (generation == seen.get()) {
            long remaining = deadline - System.currentTimeMillis();
            if (remaining <= 0) {
                return;
            }
            wait(remaining);
        }
        seen.set(generation);
    }
}
