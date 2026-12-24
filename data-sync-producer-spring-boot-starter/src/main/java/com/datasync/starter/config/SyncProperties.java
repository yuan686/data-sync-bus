package com.datasync.starter.config;

import com.datasync.common.DomainKey;
import com.datasync.common.PayloadMode;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.StringUtils;

import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 总线配置，前缀 {@code bus}。所有阈值均为可配置默认值，按 SLO 上线前回填（D-09）。
 *
 * <p>两级开关：{@code bus.outbox.enabled=true} 只装配写入；{@code bus.enabled=true} 额外装配
 * relay、回填、清理与监控。单域用 {@code bus.domain}，多域用 {@code bus.domains}（互斥）。</p>
 */
@Data
@ConfigurationProperties(prefix = "bus")
public class SyncProperties {

    private boolean enabled = false;
    private String domain;
    private List<String> domains;
    private String producer;
    private String metricsPrefix = "bus";
    /** 启动时创建缺失的生产端总线表。已有表跳过，不补列不补索引。默认 false。 */
    private boolean schemaUpdate = false;
    /** 单域默认投递模式。 */
    private String payloadMode = "PAYLOAD";
    /** 多域按域覆盖 payload-mode。 */
    private Map<String, String> domainPayloadModes = new LinkedHashMap<>();

    private Outbox outbox = new Outbox();
    private Kafka kafka = new Kafka();
    private Publisher publisher = new Publisher();
    private Republish republish = new Republish();
    private Cleanup cleanup = new Cleanup();

    public PayloadMode payloadMode(String domain) {
        String override = domainPayloadModes == null ? null : domainPayloadModes.get(domain);
        return PayloadMode.parse(StringUtils.hasText(override) ? override : payloadMode);
    }

    /** @return 该域的 topic，未配置时按域名与投递模式推导 */
    public String topic(String domain) {
        if (StringUtils.hasText(kafka.getTopic()) && !multiDomain()) {
            return kafka.getTopic();
        }
        return payloadMode(domain).defaultTopic(domain);
    }

    public String notifyChannel(String domain) {
        return StringUtils.hasText(publisher.getNotifyTopic())
                ? publisher.getNotifyTopic() : "qj:bus:outbox:" + domain;
    }

    public String republishLock(String domain) {
        return StringUtils.hasText(republish.getLockKey()) ? republish.getLockKey() : "qj:bus:republish:" + domain;
    }

    public String cleanupLock(String domain) {
        return StringUtils.hasText(cleanup.getLockKey()) ? cleanup.getLockKey() : "qj:bus:cleanup:" + domain;
    }

    /** 分片锁键，冒号分段（PERF-105）。 */
    public String shardLock(String domain, int shard) {
        return "qj:bus:relay:" + domain + ":" + shard;
    }

    public List<String> configuredDomains() {
        List<String> listed = normalize(domains);
        boolean named = StringUtils.hasText(domain);
        if (named && !listed.isEmpty()) {
            throw new IllegalStateException("bus.domain 与 bus.domains 不能同时配置");
        }
        if (!listed.isEmpty()) {
            return listed;
        }
        if (named) {
            String name = domain.trim();
            DomainKey.of(name, Object.class);
            return List.of(name);
        }
        throw new IllegalStateException("开启总线或 outbox 时必须配置 bus.domain 或 bus.domains");
    }

    public String defaultDomain() {
        return configuredDomains().get(0);
    }

    public boolean multiDomain() {
        return domains != null && !domains.isEmpty();
    }

    /** 生成单域视图；多域时 topic、频道与锁键一律按域名推导。 */
    public SyncProperties forDomain(String name) {
        if (!configuredDomains().contains(name)) {
            throw new IllegalArgumentException("未配置的数据域: " + name);
        }
        if (!multiDomain()) {
            return this;
        }
        SyncProperties view = new SyncProperties();
        view.setEnabled(enabled);
        view.setDomain(name);
        view.setProducer(producer);
        view.setMetricsPrefix(metricsPrefix);
        view.setSchemaUpdate(schemaUpdate);
        view.setPayloadMode(payloadMode);
        view.setDomainPayloadModes(domainPayloadModes);
        view.setOutbox(outbox);
        Kafka kafkaView = new Kafka();
        kafkaView.setBootstrapServers(kafka.getBootstrapServers());
        kafkaView.setProperties(kafka.getProperties());
        view.setKafka(kafkaView);
        view.setPublisher(publisher.copy());
        view.setRepublish(republish.copy());
        view.setCleanup(cleanup.copy());
        return view;
    }

    /**
     * 启动校验：lease 覆盖 Kafka 发送超时；续租间隔与 renewStaleMs 落在合法区间。
     *
     * @param deliveryTimeoutMs 实际生效的 delivery.timeout.ms
     */
    /** 分片数、领取批量和回填页大小必须落在可执行区间。 */
    public void validateLimits() {
        if (publisher.getShardCount() <= 0) {
            throw new IllegalStateException("bus.publisher.shard-count 必须大于 0");
        }
        if (publisher.getBatchSize() < 1 || publisher.getBatchSize() > 1000) {
            throw new IllegalStateException("bus.publisher.batch-size 必须在 1 到 1000 之间");
        }
        if (republish.getPageSize() < 1 || republish.getPageSize() > 1000) {
            throw new IllegalStateException("bus.republish.page-size 必须在 1 到 1000 之间");
        }
        if (republish.getRatePerSecond() < 1) {
            throw new IllegalStateException("bus.republish.rate-per-second 必须大于 0");
        }
        if (republish.getIntervalDays() < 1 || republish.getMaxFailCount() < 1 || republish.getRunBudgetMs() < 1) {
            throw new IllegalStateException("bus.republish.interval-days / max-fail-count / run-budget-ms 必须为正数");
        }
        try {
            ZoneId.of(republish.getZone());
        } catch (RuntimeException e) {
            throw new IllegalStateException("bus.republish.zone 不是合法时区: " + republish.getZone(), e);
        }
        if (publisher.getBaseBackoffMs() < 1 || publisher.getMaxBackoffMs() < publisher.getBaseBackoffMs()) {
            throw new IllegalStateException("要求 bus.publisher.base-backoff-ms >= 1 且 max-backoff-ms >= base-backoff-ms");
        }
        if (publisher.getJitterRatio() < 0 || publisher.getJitterRatio() > 1) {
            throw new IllegalStateException("bus.publisher.jitter-ratio 必须在 0 到 1 之间");
        }
        if (publisher.getMaxAttempts() < 1 || publisher.getScanIntervalMs() < 1 || publisher.getStopWaitMs() < 0) {
            throw new IllegalStateException("bus.publisher.max-attempts / scan-interval-ms 必须为正数，stop-wait-ms 不能为负");
        }
        if (publisher.getWorkerId() != null && (publisher.getWorkerId() < 0 || publisher.getWorkerId() > 2047)) {
            throw new IllegalStateException("bus.publisher.worker-id 必须在 0 到 2047 之间");
        }
        if (cleanup.getBatchSize() < 1 || cleanup.getRetainDays() < 0 || cleanup.getDeadRetainDays() < 0
                || cleanup.getBatchRetainDays() < 0) {
            throw new IllegalStateException("bus.cleanup.batch-size 必须为正数，保留天数不能为负");
        }
    }

    public void validatePublisher(long deliveryTimeoutMs) {
        configuredDomains().forEach(this::payloadMode);
        validateLimits();
        Publisher publisher = this.publisher;
        if (publisher.getLeaseMs() < deliveryTimeoutMs + 5000) {
            throw new IllegalStateException("bus.publisher.lease-ms=" + publisher.getLeaseMs()
                    + " 必须不小于 delivery.timeout.ms=" + deliveryTimeoutMs + " + 5000；加大 Kafka timeout 时须同时加大 leaseMs");
        }
        if (publisher.getRenewIntervalMs() <= 0 || publisher.getRenewIntervalMs() >= publisher.getLeaseMs() / 2) {
            throw new IllegalStateException("bus.publisher.renew-interval-ms 必须满足 0 < renewIntervalMs < leaseMs/2");
        }
        if (publisher.getRenewIntervalMs() >= publisher.getRenewStaleMs()
                || publisher.getRenewStaleMs() >= publisher.getLeaseMs()) {
            throw new IllegalStateException(
                    "必须满足 renewIntervalMs < renewStaleMs < leaseMs，当前 renewIntervalMs="
                            + publisher.getRenewIntervalMs() + " renewStaleMs=" + publisher.getRenewStaleMs()
                            + " leaseMs=" + publisher.getLeaseMs());
        }
    }

    private static List<String> normalize(List<String> raw) {
        if (raw == null || raw.isEmpty()) {
            return List.of();
        }
        List<String> names = new ArrayList<>();
        for (String item : raw) {
            if (!StringUtils.hasText(item)) {
                throw new IllegalStateException("bus.domains 含空域名");
            }
            String name = item.trim();
            if (names.contains(name)) {
                throw new IllegalStateException("bus.domains 含重复域名: " + name);
            }
            DomainKey.of(name, Object.class);
            names.add(name);
        }
        return List.copyOf(names);
    }

    @Data
    public static class Outbox {
        private boolean enabled = false;
    }

    @Data
    public static class Kafka {
        private String bootstrapServers;
        private String topic;
        private Map<String, String> properties = new LinkedHashMap<>();
    }

    /**
     * Relay 与写入参数。退避 base/max/jitter、最大重试、分片数、消息上限、批量上限
     * 全部可配置，默认值来自现状配置与 D-09 建议，不声称标准值。
     */
    @Data
    public static class Publisher {
        private int batchSize = 500;
        private int shardCount = 8;
        private long leaseMs = 45000;
        private long renewIntervalMs = 500;
        private long renewStaleMs = 2000;
        private long scanIntervalMs = 1000;
        private long stopWaitMs = 35000;
        private int maxMessageBytes = 200 * 1024;
        private long baseBackoffMs = 1000;
        private long maxBackoffMs = 30000;
        private double jitterRatio = 0.2;
        private int maxAttempts = 10;
        private long statsIntervalMs = 10000;
        private int alertRetryCount = 5;
        private long alertPendingSeconds = 10;
        private String notifyTopic;
        /** 雪花机器号（0..2047）；多实例部署时建议为每个实例配置唯一值，未配置则按进程随机分配。 */
        private Integer workerId;

        Publisher copy() {
            Publisher copy = new Publisher();
            copy.setBatchSize(batchSize);
            copy.setShardCount(shardCount);
            copy.setLeaseMs(leaseMs);
            copy.setRenewIntervalMs(renewIntervalMs);
            copy.setRenewStaleMs(renewStaleMs);
            copy.setScanIntervalMs(scanIntervalMs);
            copy.setStopWaitMs(stopWaitMs);
            copy.setMaxMessageBytes(maxMessageBytes);
            copy.setBaseBackoffMs(baseBackoffMs);
            copy.setMaxBackoffMs(maxBackoffMs);
            copy.setJitterRatio(jitterRatio);
            copy.setMaxAttempts(maxAttempts);
            copy.setStatsIntervalMs(statsIntervalMs);
            copy.setAlertRetryCount(alertRetryCount);
            copy.setAlertPendingSeconds(alertPendingSeconds);
            copy.setNotifyTopic(notifyTopic);
            copy.setWorkerId(workerId);
            return copy;
        }
    }

    @Data
    public static class Republish {
        private boolean enabled = false;
        private String cron = "0 0 1 * * ?";
        private String zone = "Asia/Shanghai";
        private int intervalDays = 30;
        private int ratePerSecond = 50;
        /** 分块大小，默认 1000（D-09）。 */
        private int pageSize = 1000;
        /** tracker 窗口；正确性不依赖它。 */
        private long snapshotWindowMs = 1000;
        private LocalTime windowStart = LocalTime.of(1, 0);
        private LocalTime windowEnd = LocalTime.of(7, 0);
        private long backpressure = 5000;
        private int maxFailCount = 3;
        private long runBudgetMs = 60000;
        private String lockKey;

        Republish copy() {
            Republish copy = new Republish();
            copy.setEnabled(enabled);
            copy.setCron(cron);
            copy.setZone(zone);
            copy.setIntervalDays(intervalDays);
            copy.setRatePerSecond(ratePerSecond);
            copy.setPageSize(pageSize);
            copy.setSnapshotWindowMs(snapshotWindowMs);
            copy.setWindowStart(windowStart);
            copy.setWindowEnd(windowEnd);
            copy.setBackpressure(backpressure);
            copy.setMaxFailCount(maxFailCount);
            copy.setRunBudgetMs(runBudgetMs);
            copy.setLockKey(lockKey);
            return copy;
        }
    }

    /** 保留窗口（D-09/D-10）：先逻辑删，窗口外物理清理作为运维动作默认关闭。 */
    @Data
    public static class Cleanup {
        private boolean enabled = true;
        private String cron = "0 30 3 * * ?";
        private int retainDays = 7;
        private int deadRetainDays = 30;
        private int batchSize = 5000;
        private int batchRetainDays = 180;
        private boolean physicalPurgeEnabled = false;
        private String lockKey;

        Cleanup copy() {
            Cleanup copy = new Cleanup();
            copy.setEnabled(enabled);
            copy.setCron(cron);
            copy.setRetainDays(retainDays);
            copy.setDeadRetainDays(deadRetainDays);
            copy.setBatchSize(batchSize);
            copy.setBatchRetainDays(batchRetainDays);
            copy.setPhysicalPurgeEnabled(physicalPurgeEnabled);
            copy.setLockKey(lockKey);
            return copy;
        }
    }
}
