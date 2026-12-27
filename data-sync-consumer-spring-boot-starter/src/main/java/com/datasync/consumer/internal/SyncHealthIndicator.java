package com.datasync.consumer.internal;

import com.datasync.consumer.SyncStatus;

import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;

/**
 * 健康检查项。未追平或已暂停为 DOWN，其余为 UP；短暂写入失败但仍在重试时不改变健康状态。
 *
 * <p>不要放进存活检查。放进就绪检查也挡不住经注册中心转发的调用，
 * 需要拦截的入口应在代码里判断 {@link SyncStatus#isCaughtUp}。</p>
 *
 * @author yuan686
 */
public final class SyncHealthIndicator {

    private SyncHealthIndicator() {
    }

    /**
     * @param status 同步状态
     * @return 健康检查项
     */
    public static HealthIndicator indicator(SyncStatus status) {
        return () -> {
            Health.Builder builder;
            if (status.isSuspended()) {
                builder = Health.down().withDetail("reason", "重试耗尽，分区已暂停");
            } else if (!status.isCaughtUp()) {
                builder = Health.down().withDetail("reason", "追平中");
            } else {
                builder = Health.up();
            }
            builder.withDetail("lag", status.getLag())
                    .withDetail("consecutiveFailures", status.getConsecutiveFailures())
                    .withDetail("suspended", status.isSuspended());
            if (status.getLastError() != null) {
                builder.withDetail("lastError", status.getLastError());
            }
            return builder.build();
        };
    }
}
