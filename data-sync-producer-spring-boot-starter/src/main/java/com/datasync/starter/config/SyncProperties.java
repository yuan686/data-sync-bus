package com.datasync.starter.config;

import com.datasync.common.domain.DomainKey;
import com.datasync.common.envelope.PayloadMode;
import com.datasync.common.support.BusConstants;
import com.datasync.starter.support.SnowflakeIdGenerator;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 总线配置，前缀 {@code bus}。所有阈值均为可配置默认值，上线前请按自身 SLO 评估。
 *
 * <p>两级开关：{@code bus.outbox.enabled=true} 只装配写入；{@code bus.enabled=true} 额外装配
 * relay、回填、清理与监控。单域用 {@code bus.domain}，多域用 {@code bus.domains}（互斥）。</p>
 *
 * @author yuan686
 */
@Data
@ConfigurationProperties(prefix = "bus")
public class SyncProperties {

    private static final String NOTIFY_CHANNEL_PREFIX = "bus:outbox:";
    private static final String REPUBLISH_LOCK_PREFIX = "bus:republish:";
    private static final String CLEANUP_LOCK_PREFIX = "bus:cleanup:";
    private static final String RELAY_LOCK_PREFIX = "bus:relay:";
    private static final int MAX_WORKER_ID = SnowflakeIdGenerator.MAX_WORKER_ID;
    private static final long LEASE_TIMEOUT_MARGIN_MS = 5000L;
    private static final String APPLICATION_NAME_PROPERTY = "spring.application.name";
    private static final String DEFAULT_PRODUCER_NAME = "unknown";
    private static final int MAX_PRODUCER_LENGTH = 128;

    /** 完整模式总开关。默认 {@code false}。 */
    private boolean enabled = false;
    /** 单域域名。与 {@link #domains} 互斥；开启任一模式后必须配置其一。 */
    private String domain;
    /** 多域域名列表。与 {@link #domain} 互斥。 */
    private List<String> domains;
    /**
     * 仅由本进程承担 relay、回填、清理和投递监控的域。为空表示开启 relay 后处理全部已配置域；
     * 列出的域之外的域仍可写 outbox，但由其它进程投递。需要 {@code bus.enabled=true}。
     */
    private List<String> relayDomains;
    /** 写入消息信封的 {@code producer} 字段。默认取 {@code spring.application.name}。 */
    private String producer;
    /**
     * 显式绑定 Starter 使用的 DataSource Bean 名。未配置时沿用容器中的 SqlSessionFactory、事务管理器与数据源；
     * 配置后由 Starter 创建专用 MyBatis 会话和事务模板，业务事务必须使用同一 DataSource 才能与 outbox 原子提交。
     */
    private String datasourceBean;
    /** 指标前缀。默认 {@code bus}。 */
    private String metricsPrefix = "bus";
    /** 启动时创建缺失的生产端总线表。已有表跳过，不补列不补索引。默认 {@code false}。 */
    private boolean schemaUpdate = false;
    /** 单域默认投递模式：{@code PAYLOAD} 或 {@code ID}。默认 {@code PAYLOAD}。 */
    private String payloadMode = "PAYLOAD";
    /** 多域按域覆盖 {@code payload-mode}。 */
    private Map<String, String> domainPayloadModes = new LinkedHashMap<>();
    /** 按域覆盖单条 Kafka 消息上限（UTF-8 字节），未配置则使用 {@code bus.publisher.max-message-bytes}。 */
    private Map<String, Integer> domainMaxMessageBytes = new LinkedHashMap<>();

    /** 只写 outbox 模式开关。 */
    private Outbox outbox = new Outbox();
    /** Kafka 连接与覆盖项。 */
    private Kafka kafka = new Kafka();
    /** Relay 领取、租约、重试与告警参数。 */
    private Publisher publisher = new Publisher();
    /** 全量回填参数。 */
    private Republish republish = new Republish();
    /** 保留窗口与逻辑清理参数。 */
    private Cleanup cleanup = new Cleanup();

    /**
     * 解析该域投递模式。{@code domainPayloadModes} 优先于 {@link #payloadMode}。
     *
     * @param domain 数据域
     * @return 该域投递模式
     */
    public PayloadMode payloadMode(String domain) {
        String override = domainPayloadModes == null ? null : domainPayloadModes.get(domain);
        return PayloadMode.parse(StringUtils.hasText(override) ? override : payloadMode);
    }

    /**
     * 该域 Kafka topic。仅单域且配置了 {@code bus.kafka.topic} 时使用自定义值，
     * 否则按域名推导为 {@code bus.v1.{domain}}。PAYLOAD 与 ID 模式使用同一名称。
     *
     * @param domain 数据域
     * @return topic 名
     */
    public String topic(String domain) {
        if (StringUtils.hasText(kafka.getTopic()) && !multiDomain()) {
            return kafka.getTopic();
        }
        return payloadMode(domain).defaultTopic(domain);
    }

    /**
     * @param domain 数据域
     * @return 该域 Redisson 广播唤醒频道
     */
    public String notifyChannel(String domain) {
        return StringUtils.hasText(publisher.getNotifyTopic())
                ? publisher.getNotifyTopic() : NOTIFY_CHANNEL_PREFIX + domain;
    }

    /**
     * @param domain 数据域
     * @return 该域回填执行锁键
     */
    public String republishLock(String domain) {
        return StringUtils.hasText(republish.getLockKey()) ? republish.getLockKey() : REPUBLISH_LOCK_PREFIX + domain;
    }

    /**
     * @param domain 数据域
     * @return 该域清理锁键
     */
    public String cleanupLock(String domain) {
        return StringUtils.hasText(cleanup.getLockKey()) ? cleanup.getLockKey() : CLEANUP_LOCK_PREFIX + domain;
    }

    /** 分片锁键，冒号分段。 */
    public String shardLock(String domain, int shard) {
        return RELAY_LOCK_PREFIX + domain + ":" + shard;
    }

    /**
     * 已配置的数据域。{@code bus.domain} 与 {@code bus.domains} 互斥，开启总线或 outbox 时必须配置其一。
     *
     * @return 域名列表，至少一项
     * @throws IllegalStateException 同时配置、含空域名、重复域名，或两者都未配置
     */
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

    /**
     * 当前进程是否承担该域的投递角色。{@code bus.enabled=false} 时始终只写；
     * 开启后若配置了 {@code relay-domains}，只有列出的域运行 relay、回填、清理和监控。
     *
     * @param domain 数据域
     * @return 是否承担该域的投递角色
     */
    public boolean shouldRelay(String domain) {
        if (!enabled) {
            return false;
        }
        List<String> selected = normalize(relayDomains);
        return selected.isEmpty() || selected.contains(domain);
    }

    /**
     * @param domain 已配置的数据域
     * @return 该域生效的单条消息上限（UTF-8 字节）
     */
    public int maxMessageBytes(String domain) {
        Integer override = domainMaxMessageBytes == null ? null : domainMaxMessageBytes.get(domain);
        return override == null ? publisher.getMaxMessageBytes() : override;
    }

    /**
     * 解析写入信封与客户端标识的 producer 名称：优先使用显式配置，否则取应用名，缺失时用 {@code unknown}。
     *
     * @param environment Spring 环境
     * @return producer 名称
     */
    public String producerName(Environment environment) {
        String name;
        if (StringUtils.hasText(producer)) {
            name = producer;
        } else {
            String applicationName = environment.getProperty(APPLICATION_NAME_PROPERTY, DEFAULT_PRODUCER_NAME);
            name = StringUtils.hasText(applicationName) ? applicationName : DEFAULT_PRODUCER_NAME;
        }
        if (name.length() > MAX_PRODUCER_LENGTH) {
            throw new IllegalStateException("生产者名称长度不能超过 " + MAX_PRODUCER_LENGTH
                    + " 个字符（bus_outbox.producer 列宽）：" + name);
        }
        return name;
    }

    /**
     * @return 默认域，取 {@code bus.domain} 或 {@code bus.domains} 的第一项
     */
    public String defaultDomain() {
        return configuredDomains().get(0);
    }

    /** @return 配置了非空 {@code bus.domains} 时为 {@code true} */
    public boolean multiDomain() {
        return domains != null && !domains.isEmpty();
    }

    /**
     * 生成独立的单域视图，按域覆盖不会修改公共配置。多域时 topic、频道与锁键一律按域名推导；
     * 单域时保留自定义 topic，并允许通过按域上限覆盖公共消息大小上限。
     */
    public SyncProperties forDomain(String name) {
        if (!configuredDomains().contains(name)) {
            throw new IllegalArgumentException("未配置的数据域: " + name);
        }
        SyncProperties view = new SyncProperties();
        view.setEnabled(enabled);
        view.setDomain(name);
        view.setRelayDomains(relayDomains);
        view.setProducer(producer);
        view.setDatasourceBean(datasourceBean);
        view.setMetricsPrefix(metricsPrefix);
        view.setSchemaUpdate(schemaUpdate);
        view.setPayloadMode(payloadMode);
        view.setDomainPayloadModes(domainPayloadModes);
        view.setDomainMaxMessageBytes(domainMaxMessageBytes);
        view.setOutbox(outbox);
        Kafka kafkaView = new Kafka();
        kafkaView.setBootstrapServers(kafka.getBootstrapServers());
        kafkaView.setProperties(kafka.getProperties());
        if (!multiDomain()) {
            kafkaView.setTopic(kafka.getTopic());
        }
        view.setKafka(kafkaView);
        view.setPublisher(publisher.copy());
        view.getPublisher().setMaxMessageBytes(maxMessageBytes(name));
        view.setRepublish(republish.copy());
        view.setCleanup(cleanup.copy());
        return view;
    }

    /**
     * 校验分片数、领取批量、回填页大小、退避、时区和清理参数是否落在可执行区间。
     *
     * @throws IllegalStateException 任一参数越界
     */
    public void validateLimits() {
        if (domainMaxMessageBytes != null) {
            for (Map.Entry<String, Integer> entry : domainMaxMessageBytes.entrySet()) {
                if (!configuredDomains().contains(entry.getKey())) {
                    throw new IllegalStateException("bus.domain-max-message-bytes 包含未配置的域：" + entry.getKey());
                }
                if (entry.getValue() == null || entry.getValue() < 1) {
                    throw new IllegalStateException("bus.domain-max-message-bytes." + entry.getKey() + " 必须大于 0");
                }
            }
        }
        if (publisher.getShardCount() <= 0) {
            throw new IllegalStateException("bus.publisher.shard-count 必须大于 0");
        }
        if (publisher.getBatchSize() < 1 || publisher.getBatchSize() > BusConstants.MAX_BATCH_SIZE) {
            throw new IllegalStateException("bus.publisher.batch-size 必须在 1 到 " + BusConstants.MAX_BATCH_SIZE + " 之间");
        }
        if (republish.getPageSize() < 1 || republish.getPageSize() > BusConstants.MAX_BATCH_SIZE) {
            throw new IllegalStateException("bus.republish.page-size 必须在 1 到 " + BusConstants.MAX_BATCH_SIZE + " 之间");
        }
        if (republish.getRatePerSecond() < 1) {
            throw new IllegalStateException("bus.republish.rate-per-second 必须大于 0");
        }
        if (republish.getIntervalDays() < 1 || republish.getMaxFailCount() < 1 || republish.getRunBudgetMs() < 1) {
            throw new IllegalStateException("bus.republish.interval-days / max-fail-count / run-budget-ms 必须为正数");
        }
        if (republish.getBackpressure() < 0) {
            throw new IllegalStateException("bus.republish.backpressure 不能为负数");
        }
        if (republish.getWindowStart() == null || republish.getWindowEnd() == null) {
            throw new IllegalStateException("bus.republish.window-start 与 window-end 不能为空");
        }
        if (republish.getCron() == null || republish.getCron().isBlank()
                || cleanup.getCron() == null || cleanup.getCron().isBlank()) {
            throw new IllegalStateException("bus.republish.cron 与 bus.cleanup.cron 不能为空");
        }
        if (publisher.getMaxMessageBytes() < 1) {
            throw new IllegalStateException("bus.publisher.max-message-bytes 必须大于 0");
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
        if (publisher.getWorkerId() != null && (publisher.getWorkerId() < 0 || publisher.getWorkerId() > MAX_WORKER_ID)) {
            throw new IllegalStateException("bus.publisher.worker-id 必须在 0 到 " + MAX_WORKER_ID + " 之间");
        }
        if (cleanup.getBatchSize() < 1 || cleanup.getRetainDays() < 0 || cleanup.getDeadRetainDays() < 0
                || cleanup.getBatchRetainDays() < 0) {
            throw new IllegalStateException("bus.cleanup.batch-size 必须为正数，保留天数不能为负");
        }
    }

    /**
     * 启动校验：lease 覆盖 Kafka 发送超时；续租间隔与 {@code renewStaleMs} 落在合法区间。
     *
     * @param deliveryTimeoutMs 实际生效的 {@code delivery.timeout.ms}
     * @throws IllegalStateException 租约或续租参数不合法
     */
    public void validatePublisher(long deliveryTimeoutMs) {
        configuredDomains().forEach(this::payloadMode);
        validateLimits();
        Publisher publisher = this.publisher;
        if (publisher.getLeaseMs() < deliveryTimeoutMs + LEASE_TIMEOUT_MARGIN_MS) {
            throw new IllegalStateException("bus.publisher.lease-ms=" + publisher.getLeaseMs()
                    + " 必须不小于 delivery.timeout.ms=" + deliveryTimeoutMs + " + " + LEASE_TIMEOUT_MARGIN_MS
                    + "；加大 Kafka timeout 时须同时加大 leaseMs");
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
        /** 只写 outbox 模式。为 {@code true} 时可不配 Redis 与 Kafka。默认 {@code false}。 */
        private boolean enabled = false;
    }

    @Data
    public static class Kafka {
        /** Kafka 地址。完整模式必填。 */
        private String bootstrapServers;
        /** 仅单域生效。默认按域名推导为 {@code bus.v1.{domain}}。 */
        private String topic;
        /** 覆盖或追加 Kafka Producer 原生配置。 */
        private Map<String, String> properties = new LinkedHashMap<>();
    }

    /**
     * Relay 与写入参数。默认值需根据实际负载和服务目标调整。
     */
    @Data
    public static class Publisher {
        /** 默认分片数。多实例同域须保持一致。 */
        public static final int DEFAULT_SHARD_COUNT = 8;

        /** 单次领取批量，1~1000。默认 500。 */
        private int batchSize = BusConstants.CHUNK_SIZE;
        /** 分片数，必须大于 0。多实例同域须保持一致。默认 8。 */
        private int shardCount = DEFAULT_SHARD_COUNT;
        /** INFLIGHT 行租约毫秒数。必须不小于 {@code delivery.timeout.ms + 5000}。默认 45000。 */
        private long leaseMs = 45000;
        /** 租约续租间隔。须满足 {@code 0 < renewIntervalMs < leaseMs/2}。默认 500。 */
        private long renewIntervalMs = 500;
        /** 续租判定失租阈值。须满足 {@code renewIntervalMs < renewStaleMs < leaseMs}。默认 2000。 */
        private long renewStaleMs = 2000;
        /** 兜底轮询间隔毫秒。默认 1000。 */
        private long scanIntervalMs = 1000;
        /** 停机等待在途发送的毫秒数。默认 35000。 */
        private long stopWaitMs = 35000;
        /** 快照或信封单条字节上限。默认 204800（200KB）。 */
        private int maxMessageBytes = 200 * 1024;
        /** 重试退避基数毫秒。默认 1000。 */
        private long baseBackoffMs = 1000;
        /** 重试退避上限毫秒。默认 30000。 */
        private long maxBackoffMs = 30000;
        /** 退避抖动比例，0~1。默认 0.2。 */
        private double jitterRatio = 0.2;
        /** 最大尝试次数，超过转死信。默认 10。 */
        private int maxAttempts = 10;
        /** 待发送重试次数告警阈值。默认 5。 */
        private int alertRetryCount = 5;
        /** outbox lag 告警阈值（秒）。默认 10。 */
        private long alertPendingSeconds = 10;
        /** Redisson 广播唤醒频道。默认 {@code bus:outbox:{domain}}。 */
        private String notifyTopic;
        /** 雪花机器号（0~2047）。多实例部署时建议每实例唯一；未配置则按进程随机分配。 */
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
            copy.setAlertRetryCount(alertRetryCount);
            copy.setAlertPendingSeconds(alertPendingSeconds);
            copy.setNotifyTopic(notifyTopic);
            copy.setWorkerId(workerId);
            return copy;
        }
    }

    @Data
    public static class Republish {
        /** 是否按 cron 自动创建定期回填批次。默认 {@code false}。 */
        private boolean enabled = false;
        /** 定期建批 cron，时区取 {@link #zone}。默认每天 01:00。 */
        private String cron = "0 0 1 * * ?";
        /** 回填时区，用于 window、cron 与批次时间。默认 {@code Asia/Shanghai}。 */
        private String zone = "Asia/Shanghai";
        /** 定期批次最小间隔天数。默认 30。 */
        private int intervalDays = 30;
        /** 回填速率，行/秒。默认 50。 */
        private int ratePerSecond = 50;
        /** 每页读取主键数，1~1000。默认 1000。 */
        private int pageSize = 1000;
        /** 夜间窗口开始。默认 01:00。 */
        private LocalTime windowStart = LocalTime.of(1, 0);
        /** 夜间窗口结束。start 晚于 end 表示跨天。默认 07:00。 */
        private LocalTime windowEnd = LocalTime.of(7, 0);
        /** REPUBLISH 未投递行达到该值时暂停回填。默认 5000。 */
        private long backpressure = 5000;
        /** 批次连续失败上限，达到后置 FAILED。默认 3。 */
        private int maxFailCount = 3;
        /** 单次 tick 执行时间预算毫秒。默认 60000。 */
        private long runBudgetMs = 60000;
        /** 回填执行锁键。默认 {@code bus:republish:{domain}}。 */
        private String lockKey;

        Republish copy() {
            Republish copy = new Republish();
            copy.setEnabled(enabled);
            copy.setCron(cron);
            copy.setZone(zone);
            copy.setIntervalDays(intervalDays);
            copy.setRatePerSecond(ratePerSecond);
            copy.setPageSize(pageSize);
            copy.setWindowStart(windowStart);
            copy.setWindowEnd(windowEnd);
            copy.setBackpressure(backpressure);
            copy.setMaxFailCount(maxFailCount);
            copy.setRunBudgetMs(runBudgetMs);
            copy.setLockKey(lockKey);
            return copy;
        }
    }

    /**
     * 保留窗口：对保留期外的已处理行做逻辑删除。
     */
    @Data
    public static class Cleanup {
        /** 是否执行清理。默认 {@code true}。 */
        private boolean enabled = true;
        /** 清理 cron，时区取 {@code bus.republish.zone}。默认每天 03:30。 */
        private String cron = "0 30 3 * * ?";
        /** outbox 已处理行保留天数。默认 7。 */
        private int retainDays = 7;
        /** 已处理死信保留天数。默认 30。 */
        private int deadRetainDays = 30;
        /** 每批清理行数。默认 5000。 */
        private int batchSize = 5000;
        /** {@code DONE} 批次保留天数。默认 180。 */
        private int batchRetainDays = 180;
        /** 清理锁键。默认 {@code bus:cleanup:{domain}}。 */
        private String lockKey;

        Cleanup copy() {
            Cleanup copy = new Cleanup();
            copy.setEnabled(enabled);
            copy.setCron(cron);
            copy.setRetainDays(retainDays);
            copy.setDeadRetainDays(deadRetainDays);
            copy.setBatchSize(batchSize);
            copy.setBatchRetainDays(batchRetainDays);
            copy.setLockKey(lockKey);
            return copy;
        }
    }
}
