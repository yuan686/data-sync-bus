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
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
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

    private static final String OWNER = hostName() + ":" + UUID.randomUUID().toString().substring(0, 8);

    @Bean(destroyMethod = "close")
    @ConditionalOnMissingBean(Producer.class)
    public Producer<String, String> kafkaProducer(SyncProperties properties) {
        SyncProperties.Kafka kafka = properties.getKafka();
        if (!StringUtils.hasText(kafka.getBootstrapServers())) {
            throw new IllegalStateException("开启总线必须配置 bus.kafka.bootstrap-servers");
        }
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30000);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10000);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10000);
        config.put(ProducerConfig.CLIENT_ID_CONFIG, "bus-" + properties.defaultDomain() + "-" + OWNER);
        config.putAll(kafka.getProperties());
        long deliveryTimeoutMs = Long.parseLong(String.valueOf(
                config.getOrDefault(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30000)));
        properties.validatePublisher(deliveryTimeoutMs);
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new KafkaProducer<>(config);
    }

    @Bean
    @ConditionalOnMissingBean(DeadLetterService.class)
    public DeadLetterService deadLetterService(DeadLetterMapper mapper, OutboxStore outboxStore,
                                               SnowflakeIdGenerator ids, SyncProperties properties) {
        return new DeadLetterService(mapper, outboxStore, ids, properties.getPublisher().getShardCount());
    }

    @Bean
    public ProducerLifecycle producerLifecycle(DomainRegistry registry, SyncProperties properties) {
        properties.validatePublisher(deliveryTimeoutMs(properties));
        return new ProducerLifecycle(registry);
    }

    private static long deliveryTimeoutMs(SyncProperties properties) {
        Object value = properties.getKafka().getProperties().get("delivery.timeout.ms");
        if (value == null) {
            return 30000L;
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
        scheduler.setPoolSize(4);
        scheduler.setDaemon(true);
        scheduler.setThreadNamePrefix("bus-schedule-");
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
        String host = System.getenv("HOSTNAME");
        if (StringUtils.hasText(host)) {
            return host;
        }
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "unknown";
        }
    }
}
