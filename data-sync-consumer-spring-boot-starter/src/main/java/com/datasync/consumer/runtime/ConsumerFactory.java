package com.datasync.consumer.runtime;

import com.datasync.common.support.BusConstants;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Supplier;

/**
 * 消费者工厂与必填项校验：位点提交、起始位置、反序列化器由 SDK 固定，不接受覆盖。
 *
 * @author yuan686
 */
public final class ConsumerFactory {

    private static final Set<String> RESERVED_KAFKA_PROPERTIES = Set.of(
            ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
            ConsumerConfig.GROUP_ID_CONFIG,
            ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,
            ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
            ConsumerConfig.MAX_POLL_RECORDS_CONFIG,
            ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
            ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG);
    private static final String OFFSET_RESET_EARLIEST = "earliest";
    private static final String OFFSET_RESET_LATEST = "latest";
    private static final Duration MIN_RETRY_BACKOFF = Duration.ofSeconds(1);
    private static final long DEFAULT_MAX_POLL_INTERVAL_MS = 300_000L;

    private ConsumerFactory() {
    }

    /**
     * 校验消费端必填项、保留 Kafka 属性及重试预算是否小于轮询超时
     * @param properties 配置属性
     * @param prefix 配置前缀，用于错误提示
     */
    public static void validate(ConsumerProperties properties, String prefix) {
        if (!StringUtils.hasText(properties.getBootstrapServers())) {
            throw new IllegalStateException("数据同步配置不完整：" + prefix
                    + ".bootstrap-servers 不能为空，请配置 Kafka 服务地址");
        }
        if (!StringUtils.hasText(properties.getGroupId())) {
            throw new IllegalStateException("数据同步配置不完整：" + prefix
                    + ".group-id 不能为空，且不同服务不得共用消费组");
        }
        if (!StringUtils.hasText(properties.getTopic())) {
            throw new IllegalStateException("数据同步配置不完整：" + prefix
                    + ".topic 不能为空，请指定要订阅的主题");
        }
        if (properties.getBatchSize() < 1 || properties.getBatchSize() > BusConstants.MAX_BATCH_SIZE) {
            throw new IllegalStateException(prefix + ".batch-size 应在 1 到 " + BusConstants.MAX_BATCH_SIZE
                    + " 之间，当前配置为 " + properties.getBatchSize());
        }
        if (properties.getMaxAttempts() < 1 || properties.getMaxAttempts() > BusConstants.MAX_ATTEMPTS) {
            throw new IllegalStateException(prefix + ".max-attempts 应在 1 到 " + BusConstants.MAX_ATTEMPTS
                    + " 之间，当前配置为 " + properties.getMaxAttempts());
        }
        if (properties.getAlertAfterFailures() < 1) {
            throw new IllegalStateException(prefix + ".alert-after-failures 必须大于等于 1");
        }
        if (properties.getConcurrency() < 1 || properties.getConcurrency() > BusConstants.MAX_CONCURRENCY) {
            throw new IllegalStateException(prefix + ".concurrency 应在 1 到 " + BusConstants.MAX_CONCURRENCY
                    + " 之间，当前配置为 " + properties.getConcurrency());
        }
        if (properties.isRebuild() && properties.getConcurrency() > 1) {
            throw new IllegalStateException(prefix + " 的 rebuild=true 必须使用 concurrency=1；"
                    + "重建会重置该消费组的位点，不能让多个消费者并发启动");
        }
        if (properties.getRetryBackoffMax() == null
                || properties.getRetryBackoffMax().compareTo(MIN_RETRY_BACKOFF) < 0) {
            throw new IllegalStateException(prefix + ".retry-backoff-max 不得小于 1 秒，"
                    + "它只限制单次等待；尝试次数请配置 max-attempts");
        }
        if (properties.getPollTimeout() == null || properties.getPollTimeout().isNegative()) {
            throw new IllegalStateException(prefix + ".poll-timeout 不能为负数，请检查消费轮询超时配置");
        }
        if (properties.getGroupId().length() > BusConstants.MAX_NAME_LENGTH
                || properties.getTopic().length() > BusConstants.MAX_NAME_LENGTH) {
            throw new IllegalStateException(prefix + " 的 group-id 与 topic 长度不得超过 "
                    + BusConstants.MAX_NAME_LENGTH + " 个字符");
        }
        if (!OFFSET_RESET_EARLIEST.equals(properties.getAutoOffsetReset())
                && !OFFSET_RESET_LATEST.equals(properties.getAutoOffsetReset())) {
            throw new IllegalStateException(prefix + ".auto-offset-reset 只支持 earliest 或 latest，当前="
                    + properties.getAutoOffsetReset());
        }
        validateKafkaProperties(properties, prefix);
        validatePollBudget(properties, prefix);
    }

    /** 校验调用方附加的 Kafka 原生属性不与 starter 统一管理的配置冲突。 */
    private static void validateKafkaProperties(ConsumerProperties properties, String prefix) {
        for (String key : properties.getKafkaProperties().keySet()) {
            if (RESERVED_KAFKA_PROPERTIES.contains(key)) {
                throw new IllegalStateException(prefix + ".kafka-properties 不允许覆盖 " + key
                        + "；提交方式、起始位点、反序列化器、消费组和批大小由 starter 统一管理");
            }
        }
        if (properties.getConcurrency() > 1
                && properties.getKafkaProperties().containsKey(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG)) {
            throw new IllegalStateException(prefix + ".concurrency 大于 1 时不能配置 "
                    + ConsumerConfig.GROUP_INSTANCE_ID_CONFIG + "；同组多个消费者必须使用不同的静态成员 ID");
        }
    }

    /**
     * 分组重试等待期间不会 poll；最坏等待必须留在 max.poll.interval.ms 内，否则消费者会被踢出消费组。
     * 业务处理本身的耗时仍需由接入方控制在该间隔内。
     */
    private static void validatePollBudget(ConsumerProperties properties, String prefix) {
        long maxPollIntervalMs = DEFAULT_MAX_POLL_INTERVAL_MS;
        String configured = properties.getKafkaProperties().get(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG);
        if (StringUtils.hasText(configured)) {
            try {
                maxPollIntervalMs = Long.parseLong(configured.trim());
            } catch (NumberFormatException e) {
                throw new IllegalStateException(prefix + ".kafka-properties."
                        + ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG + " 必须是毫秒整数", e);
            }
        }
        if (maxPollIntervalMs <= 0) {
            throw new IllegalStateException(prefix + ".kafka-properties."
                    + ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG + " 必须大于 0");
        }
        RetryPolicy retry = new RetryPolicy(properties.getMaxAttempts(), properties.getRetryBackoffMax());
        long retryWaitMs = 0;
        for (int failed = 1; failed < properties.getMaxAttempts(); failed++) {
            long wait = retry.backoffMs(failed);
            retryWaitMs = retryWaitMs > Long.MAX_VALUE - wait ? Long.MAX_VALUE : retryWaitMs + wait;
        }
        if (retryWaitMs >= maxPollIntervalMs) {
            throw new IllegalStateException(prefix + " 的最坏重试等待 " + retryWaitMs
                    + "ms 必须小于 max.poll.interval.ms=" + maxPollIntervalMs
                    + "ms；请减少 max-attempts / retry-backoff-max 或增大 max.poll.interval.ms");
        }
    }

    /** 每次调用新建一个消费者：消费者不是线程安全的。 */
    public static Supplier<Consumer<String, String>> factory(ConsumerProperties properties) {
        return () -> {
            Map<String, Object> config = new HashMap<>(properties.getKafkaProperties());
            config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.getBootstrapServers());
            config.put(ConsumerConfig.GROUP_ID_CONFIG, properties.getGroupId());
            config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, properties.getAutoOffsetReset());
            config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, properties.getBatchSize());
            config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            return new KafkaConsumer<>(config);
        };
    }
}
