package com.datasync.starter.monitoring;

import com.datasync.starter.config.SyncProperties;
import com.datasync.starter.delivery.DeliveryMetrics;
import com.datasync.starter.outbox.OutboxStore;
import lombok.extern.slf4j.Slf4j;

/**
 * 定期刷新 outbox 指标并对关键失败路径告警，关键字「总线告警」。
 * 告警阈值全部来自配置，不声称标准值。
 *
 * @author yuan686
 */
@Slf4j
public class DeliveryMonitor {

    private final OutboxStore outboxStore;
    private final DeliveryMetrics metrics;
    private final SyncProperties.Publisher config;
    private final String domain;

    public DeliveryMonitor(OutboxStore outboxStore, DeliveryMetrics metrics, SyncProperties properties) {
        this.outboxStore = outboxStore;
        this.metrics = metrics;
        this.config = properties.getPublisher();
        this.domain = properties.getDomain();
    }

    /**
     * 检查待投递堆积与死信并输出可检索的总线告警
     */
    public void check() {
        long pending;
        Long lag;
        long dead;
        Integer maxAttempts;
        try {
            pending = outboxStore.countPending(domain);
            lag = outboxStore.oldestPendingSeconds(domain);
            dead = outboxStore.countDead(domain);
            maxAttempts = outboxStore.maxAttempts(domain);
        } catch (RuntimeException e) {
            log.error("总线告警 {} 统计 outbox 失败", domain, e);
            return;
        }
        metrics.refresh(pending, lag, dead);
        if (lag != null && lag > config.getAlertPendingSeconds()) {
            log.error("总线告警 {} outbox 积压 lag={}s pending={}", domain, lag, pending);
        }
        if (dead > 0) {
            log.error("总线告警 {} 存在死信 dead={}，请处理后在死信表重放", domain, dead);
        }
        if (maxAttempts != null && maxAttempts >= config.getAlertRetryCount()) {
            log.error("总线告警 {} 发送重试次数偏高 maxAttempts={} pending={}", domain, maxAttempts, pending);
        }
    }
}
