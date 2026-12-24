package com.datasync.starter.outbox;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证 WakeupSignal 的行为。
 * @author yuan686
 */
class WakeupSignalTest {

    @Test
    void signalDuringBusyWorkIsSeenByNextAwait() throws Exception {
        WakeupSignal signal = new WakeupSignal();
        signal.signal();

        long started = System.nanoTime();
        signal.await(1000);
        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < 200);
    }

    @Test
    void notifyAllWakesEveryWaitingShardThread() throws Exception {
        WakeupSignal signal = new WakeupSignal();
        int waiters = 4;
        CountDownLatch ready = new CountDownLatch(waiters);
        CountDownLatch done = new CountDownLatch(waiters);
        AtomicInteger woke = new AtomicInteger();
        for (int i = 0; i < waiters; i++) {
            Thread thread = new Thread(() -> {
                try {
                    ready.countDown();
                    signal.await(2000);
                    woke.incrementAndGet();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
            thread.start();
        }
        assertTrue(ready.await(2, TimeUnit.SECONDS));
        Thread.sleep(50);
        signal.signal();
        assertTrue(done.await(1, TimeUnit.SECONDS));
        assertEquals(waiters, woke.get());
    }
}
