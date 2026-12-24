package com.datasync.starter.delivery;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 投递可观测：核心是 outbox lag（最老未投递事件年龄）+ 未投递行数 + 死信量，
 * 另计 sent/retry 速率。没有 MeterRegistry 时只保留空实现，便于轻量构造与测试。
 *
 * @author yuan686
 */
public class DeliveryMetrics {

    private final AtomicLong pending = new AtomicLong();
    private final AtomicLong lagSeconds = new AtomicLong();
    private final AtomicLong deadRows = new AtomicLong();
    private final Counter sent;
    private final Counter retry;
    private final Counter dead;

    public DeliveryMetrics(MeterRegistry registry, String prefix, String domain) {
        if (registry == null) {
            sent = retry = dead = null;
            return;
        }
        Gauge.builder(prefix + ".outbox.pending", pending, AtomicLong::get).tag("domain", domain)
                .description("未投递行数").register(registry);
        Gauge.builder(prefix + ".outbox.lag.seconds", lagSeconds, AtomicLong::get).tag("domain", domain)
                .description("最老未投递事件年龄（秒）").register(registry);
        Gauge.builder(prefix + ".outbox.dead", deadRows, AtomicLong::get).tag("domain", domain)
                .description("死信条数").register(registry);
        sent = Counter.builder(prefix + ".sent").tag("domain", domain).description("投递成功数").register(registry);
        retry = Counter.builder(prefix + ".retry").tag("domain", domain).description("可重试失败数").register(registry);
        dead = Counter.builder(prefix + ".dead").tag("domain", domain).description("进入死信数").register(registry);
    }

    public void sent(int n) {
        increment(sent, n);
    }

    public void failed(int n) {
        increment(retry, n);
    }

    public void dead(int n) {
        increment(dead, n);
    }

    public void refresh(long pendingCount, Long oldestSeconds, long deadCount) {
        pending.set(pendingCount);
        lagSeconds.set(oldestSeconds == null ? 0 : oldestSeconds);
        deadRows.set(deadCount);
    }

    private static void increment(Counter counter, int n) {
        if (counter != null && n > 0) {
            counter.increment(n);
        }
    }
}
