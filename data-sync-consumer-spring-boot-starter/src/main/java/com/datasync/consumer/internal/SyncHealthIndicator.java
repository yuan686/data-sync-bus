package com.datasync.consumer.internal;

import com.datasync.consumer.SyncStatus;

import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;

/**
 * 健康检查项。未追平 DOWN，已追平 UP，之后写入失败也保持 UP。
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
            Health.Builder builder = status.isCaughtUp() ? Health.up() : Health.down().withDetail("reason", "追平中");
            builder.withDetail("lag", status.getLag())
                    .withDetail("consecutiveFailures", status.getConsecutiveFailures());
            if (status.getLastError() != null) {
                builder.withDetail("lastError", status.getLastError());
            }
            return builder.build();
        };
    }
}
