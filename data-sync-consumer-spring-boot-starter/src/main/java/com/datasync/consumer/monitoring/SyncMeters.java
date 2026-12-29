package com.datasync.consumer.monitoring;

import com.datasync.common.envelope.ChangeSource;
import com.datasync.consumer.change.Change;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;

/**
 * 注册同步指标。前缀为 {@code data-sync.consumer.{domain}}。
 *
 * @author yuan686
 */
public final class SyncMeters {

    private static final double[] LATENCY_PERCENTILES = {0.5, 0.95, 0.99};

    private SyncMeters() {
    }

    /**
     * 注册消费端 Micrometer 指标并绑定到指定追平状态
     * @param registry 注册表或指标注册表
     * @param prefix 配置前缀，用于错误提示
     * @param status 追平状态
     */
    public static SyncMetrics register(MeterRegistry registry, String prefix, SyncStatus status) {
        Gauge.builder(prefix + ".lag", status, SyncStatus::getLag)
                .description("本实例分区未消费的消息条数之和，未知为 -1").register(registry);
        Gauge.builder(prefix + ".consecutive_failures", status, SyncStatus::getConsecutiveFailures)
                .description("连续写入失败次数").register(registry);
        Gauge.builder(prefix + ".caught_up", status, s -> s.isCaughtUp() ? 1 : 0)
                .description("是否已追平（本仓库业务特定设计，非业界标准）").register(registry);
        Gauge.builder(prefix + ".suspended", status, s -> s.isSuspended() ? 1 : 0)
                .description("是否因重试耗尽而暂停").register(registry);
        Timer latency = Timer.builder(prefix + ".e2e_latency")
                .description("outbox 写入到下游表写入成功的时延")
                .publishPercentiles(LATENCY_PERCENTILES).register(registry);
        Counter change = Counter.builder(prefix + ".messages").tag("source", ChangeSource.CHANGE.name())
                .register(registry);
        Counter republish = Counter.builder(prefix + ".messages").tag("source", ChangeSource.REPUBLISH.name())
                .register(registry);
        Counter retry = Counter.builder(prefix + ".retries")
                .description("失败后仍继续尝试的次数").register(registry);
        Counter suspended = Counter.builder(prefix + ".suspensions")
                .description("重试预算耗尽而暂停分区的次数").register(registry);
        return new SyncMetrics() {
            @Override
            public void onWritten(List<? extends Change<?>> changes) {
                OffsetDateTime now = OffsetDateTime.now();
                for (Change<?> c : changes) {
                    (c.getSource() == ChangeSource.REPUBLISH ? republish : change).increment();
                    if (c.getOccurredAt() != null) {
                        Duration d = Duration.between(c.getOccurredAt(), now);
                        if (!d.isNegative()) {
                            latency.record(d);
                        }
                    }
                }
            }

            @Override
            public void onRetry(int failedAttempts, long backoffMs) {
                retry.increment();
            }

            @Override
            public void onSuspended(int failedAttempts) {
                suspended.increment();
            }
        };
    }
}
