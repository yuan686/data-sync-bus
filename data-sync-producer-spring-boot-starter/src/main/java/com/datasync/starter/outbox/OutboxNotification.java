package com.datasync.starter.outbox;

import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RTopic;
import org.redisson.api.RedissonClient;
import org.redisson.api.listener.StatusListener;
import org.redisson.client.codec.StringCodec;
import org.springframework.context.SmartLifecycle;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * 事务提交后唤醒 relay：本域进程内唤醒 + 跨实例经 Redisson 频道广播。
 * 通知只带数据域、不带数据；丢了也不影响正确性，兜底靠 scanIntervalMs 轮询。
 *
 * @author yuan686
 */
@Slf4j
public class OutboxNotification implements SmartLifecycle {

    private final Object txKey = new Object();
    private final RTopic topic;
    private final String domain;
    private final WakeupSignal wakeup;
    private volatile boolean running;
    private int listenerId = -1;
    private int statusListenerId = -1;

    public OutboxNotification(RedissonClient redisson, String channel, String domain, WakeupSignal wakeup) {
        this.topic = redisson == null ? null : redisson.getTopic(channel, StringCodec.INSTANCE);
        this.domain = domain;
        this.wakeup = wakeup;
    }

    /** 当前事务提交后通知一次；无事务时立即通知。回滚不通知。 */
    public void afterCommit() {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            notifyNow();
            return;
        }
        if (TransactionSynchronizationManager.hasResource(txKey)) {
            return;
        }
        TransactionSynchronizationManager.bindResource(txKey, Boolean.TRUE);
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void afterCommit() {
                notifyNow();
            }

            @Override
            public void afterCompletion(int status) {
                TransactionSynchronizationManager.unbindResourceIfPossible(txKey);
            }
        });
    }

    /** 立即唤醒：进程内信号 + 异步广播；广播失败只告警，不影响业务事务。 */
    public void notifyNow() {
        wakeup.signal();
        if (topic == null) {
            return;
        }
        try {
            topic.publishAsync(domain).whenComplete((count, e) -> {
                if (e != null) {
                    log.warn("总线 {} → 发布唤醒通知失败，等待兜底扫描", domain, e);
                }
            });
        } catch (RuntimeException e) {
            log.warn("总线 {} → 发布唤醒通知失败，等待兜底扫描", domain, e);
        }
    }

    @Override
    public void start() {
        if (topic == null) {
            running = true;
            return;
        }
        try {
            listenerId = topic.addListener(String.class, (channel, msg) -> {
                if (domain.equals(msg)) {
                    wakeup.signal();
                }
            });
            statusListenerId = topic.addListener(new StatusListener() {
                @Override
                public void onSubscribe(String channel) {
                }

                @Override
                public void onUnsubscribe(String channel) {
                    if (running) {
                        log.error("总线告警 {} 唤醒订阅断开，退化为 scanIntervalMs 扫描", domain);
                    }
                }
            });
            running = true;
        } catch (RuntimeException e) {
            log.error("总线告警 {} 启动唤醒订阅失败，退化为 scanIntervalMs 扫描", domain, e);
            try {
                if (listenerId >= 0) {
                    topic.removeListener(listenerId);
                    listenerId = -1;
                }
                if (statusListenerId >= 0) {
                    topic.removeListener(statusListenerId);
                    statusListenerId = -1;
                }
            } catch (RuntimeException cleanup) {
                log.warn("总线 {} → 清理已注册唤醒监听失败", domain, cleanup);
            }
            running = true;
        }
    }

    @Override
    public void stop() {
        running = false;
        if (topic == null) {
            return;
        }
        try {
            if (listenerId >= 0) {
                topic.removeListener(listenerId);
                listenerId = -1;
            }
            if (statusListenerId >= 0) {
                topic.removeListener(statusListenerId);
                statusListenerId = -1;
            }
        } catch (RuntimeException e) {
            log.error("总线告警 {} 取消唤醒订阅失败", domain, e);
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
