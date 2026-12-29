package com.datasync.starter.config;

import com.datasync.starter.delivery.DeadLetterService;
import com.datasync.starter.delivery.RelayWorker;
import com.datasync.starter.domain.DomainRegistry;
import com.datasync.starter.mapper.DeadLetterMapper;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.support.SnowflakeIdGenerator;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.StringUtils;

import java.net.InetAddress;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * relay 投递、回填、清理与监控的装配；只在 bus.enabled=true 且 classpath 有 KafkaProducer 时生效。
 *
 * @author yuan686
 */
@AutoConfiguration(after = OutboxAutoConfiguration.class)
@ConditionalOnProperty(prefix = "bus", name = "enabled", havingValue = "true")
@ConditionalOnClass(name = "org.apache.kafka.clients.producer.KafkaProducer")
public class ProducerAutoConfiguration {

    private static final int OWNER_SUFFIX_LENGTH = 8;
    private static final String OWNER = hostName() + ":" + UUID.randomUUID().toString().substring(0, OWNER_SUFFIX_LENGTH);
    /** 为 Kafka key、请求头和批次预留的空间；业务载荷上限不能贴近 producer 请求上限。 */
    private static final long REQUEST_HEADROOM_BYTES = 16 * 1024L;
    private static final int LINGER_MS = 20;
    private static final int DELIVERY_TIMEOUT_MS = 30_000;
    private static final long DEFAULT_DELIVERY_TIMEOUT_MS = DELIVERY_TIMEOUT_MS;
    private static final int REQUEST_TIMEOUT_MS = 10_000;
    private static final int MAX_BLOCK_MS = 10_000;
    private static final long DEFAULT_MAX_REQUEST_SIZE = 1_048_576L;
    private static final int MAX_IN_FLIGHT_REQUESTS = 5;
    private static final String CLIENT_ID_PREFIX = "bus-";
    private static final int SCHEDULER_POOL_SIZE = 4;
    private static final String SCHEDULER_THREAD_PREFIX = "bus-schedule-";
    private static final String UNKNOWN_HOST = "unknown";
    private static final String HOSTNAME_ENV = "HOSTNAME";

    /**
     * 创建 Kafka 字符串消息生产者
     * @param properties 配置属性
     */
    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(Producer.class)
    public Producer<String, String> kafkaProducer(SyncProperties properties) {
        SyncProperties.Kafka kafka = properties.getKafka();
        if (!StringUtils.hasText(kafka.getBootstrapServers())) {
            throw new IllegalStateException("开启总线必须配置 bus.kafka.bootstrap-servers");
        }
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.LINGER_MS_CONFIG, LINGER_MS);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, DELIVERY_TIMEOUT_MS);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, REQUEST_TIMEOUT_MS);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, MAX_BLOCK_MS);
        config.put(ProducerConfig.CLIENT_ID_CONFIG, CLIENT_ID_PREFIX + properties.defaultDomain() + "-" + OWNER);
        config.putAll(kafka.getProperties());
        validateMessageSizeBudget(properties, config);
        long deliveryTimeoutMs = Long.parseLong(String.valueOf(
                config.getOrDefault(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, DEFAULT_DELIVERY_TIMEOUT_MS)));
        properties.validatePublisher(deliveryTimeoutMs);
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, MAX_IN_FLIGHT_REQUESTS);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new KafkaProducer<>(config);
    }

    private static void validateMessageSizeBudget(SyncProperties properties, Map<String, Object> producerConfig) {
        long maxRequestBytes = positiveLong(producerConfig.getOrDefault(ProducerConfig.MAX_REQUEST_SIZE_CONFIG,
                DEFAULT_MAX_REQUEST_SIZE), ProducerConfig.MAX_REQUEST_SIZE_CONFIG);
        int largestDomainLimit = properties.configuredDomains().stream()
                .mapToInt(properties::maxMessageBytes).max().orElse(0);
        if (largestDomainLimit <= 0 || largestDomainLimit + REQUEST_HEADROOM_BYTES <= maxRequestBytes) {
            return;
        }
        throw new IllegalStateException("最大的按域消息上限 " + largestDomainLimit
                + " 字节加上请求预留 " + REQUEST_HEADROOM_BYTES + " 字节超过 KafkaProducer "
                + ProducerConfig.MAX_REQUEST_SIZE_CONFIG + "=" + maxRequestBytes
                + "；请调大 bus.kafka.properties.max.request.size，同时确认 Broker 的 message.max.bytes");
    }

    private static long positiveLong(Object value, String name) {
        long parsed;
        try {
            parsed = value instanceof Number number ? number.longValue() : Long.parseLong(String.valueOf(value));
        } catch (NumberFormatException e) {
            throw new IllegalStateException("bus.kafka.properties." + name + " 不是合法整数", e);
        }
        if (parsed <= 0) {
            throw new IllegalStateException("bus.kafka.properties." + name + " 必须大于 0");
        }
        return parsed;
    }

    /**
     * 创建死信查询与人工重放服务
     * @param mapper MyBatis Mapper
     * @param outboxStore outbox 状态存储
     * @param ids 主键集合
     * @param properties 配置属性
     * @return 死信查询与人工重放服务
     */
    @Bean
    @ConditionalOnMissingBean(DeadLetterService.class)
    public DeadLetterService deadLetterService(DeadLetterMapper mapper, OutboxStore outboxStore,
                                               SnowflakeIdGenerator ids, SyncProperties properties,
                                               @Qualifier("busTransactionTemplate") TransactionTemplate tx) {
        return new DeadLetterService(mapper, outboxStore, ids, properties.getPublisher().getShardCount(), tx);
    }

    /**
     * 创建生产端生命周期管理器
     * @param registry 注册表或指标注册表
     * @param properties 配置属性
     * @return 生产端生命周期管理器
     */
    @Bean
    public ProducerLifecycle producerLifecycle(DomainRegistry registry, SyncProperties properties) {
        properties.validatePublisher(deliveryTimeoutMs(properties));
        return new ProducerLifecycle(registry);
    }

    private static long deliveryTimeoutMs(SyncProperties properties) {
        Object value = properties.getKafka().getProperties().get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG);
        if (value == null) {
            return DEFAULT_DELIVERY_TIMEOUT_MS;
        }
        try {
            return Long.parseLong(String.valueOf(value));
        } catch (NumberFormatException e) {
            throw new IllegalStateException("bus.kafka.properties.delivery.timeout.ms 不是合法毫秒数", e);
        }
    }

    /** 调度器不注册为 Bean，避免顶掉接入方的默认调度器；四个线程对应四类任务，回填占用时不耽误租约回收。 */
    @Bean
    public DomainScheduler domainScheduler(SyncProperties properties, DomainRegistry registry) {
        ThreadPoolTaskScheduler scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(SCHEDULER_POOL_SIZE);
        scheduler.setDaemon(true);
        scheduler.setThreadNamePrefix(SCHEDULER_THREAD_PREFIX);
        return new DomainScheduler(properties, scheduler,
                () -> registry.executors().forEach(e -> e.createScheduledBatch()),
                () -> {
                    registry.monitors().forEach(m -> m.check());
                    registry.executors().forEach(e -> e.tick());
                },
                () -> registry.cleaners().forEach(c -> c.clean()),
                () -> registry.workers().forEach(RelayWorker::sweepExpired));
    }

    private static String hostName() {
        String host = System.getenv(HOSTNAME_ENV);
        if (StringUtils.hasText(host)) {
            return host;
        }
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return UNKNOWN_HOST;
        }
    }
}
