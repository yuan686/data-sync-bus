package com.datasync.starter.delivery;

import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.outbox.WakeupSignal;
import org.junit.jupiter.api.Test;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.client.RedisConnectionException;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Redis 宕机或网络抖动时：分片锁不可用不得杀死 relay 工作线程；
 * Redis 恢复后线程应继续领取并发送，消息不因 Redis 故障停摆。
 *
 * @author yuan686
 */
class RelayWorkerRedisOutageTest {

    @Test
    void workerThreadSurvivesRedisOutageAndResumesAfterRecovery() throws Exception {
        RelayStateService state = mock(RelayStateService.class);
        MessageDispatcher dispatcher = mock(MessageDispatcher.class);
        DeliveryMetrics metrics = mock(DeliveryMetrics.class);
        RedissonClient redisson = mock(RedissonClient.class);
        RLock lock = mock(RLock.class);
        when(redisson.getLock(anyString())).thenReturn(lock);

        // 前 3 次 tryLock 抛 Redis 连接异常（模拟 Redis 宕机），之后恢复放行
        AtomicInteger failuresLeft = new AtomicInteger(3);
        CountDownLatch acquiredAfterRecovery = new CountDownLatch(2);
        when(lock.tryLock(anyLong(), anyLong(), any(TimeUnit.class))).thenAnswer(invocation -> {
            if (failuresLeft.decrementAndGet() >= 0) {
                throw new RedisConnectionException("模拟 Redis 连接失败");
            }
            acquiredAfterRecovery.countDown();
            return true;
        });

        CountDownLatch claimedAfterRecovery = new CountDownLatch(1);
        when(state.claim(anyString(), anyInt(), anyInt(), anyLong())).thenAnswer(invocation -> {
            claimedAfterRecovery.countDown();
            return List.of();
        });

        SyncProperties.Publisher config = new SyncProperties.Publisher();
        config.setBatchSize(10);
        config.setMaxAttempts(3);
        config.setScanIntervalMs(10);
        RelayWorker worker = new RelayWorker("outage", Set.of(0), config, redisson, state, dispatcher, metrics,
                new WakeupSignal(), new BackoffPolicy(1000, 30_000, 0, () -> 0), shard -> "bus:test:lock:" + shard);

        worker.start();
        try {
            assertThat(acquiredAfterRecovery.await(10, TimeUnit.SECONDS))
                    .as("线程应在 Redis 故障后存活并重新拿到分片锁")
                    .isTrue();
            assertThat(claimedAfterRecovery.await(5, TimeUnit.SECONDS))
                    .as("恢复后应继续执行领取循环")
                    .isTrue();
        } finally {
            worker.stop();
        }
    }
}
