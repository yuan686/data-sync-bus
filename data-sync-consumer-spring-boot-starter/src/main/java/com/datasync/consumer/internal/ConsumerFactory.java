package com.datasync.consumer.internal;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.util.StringUtils;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

/**
 * 消费者工厂与必填项校验：位点提交、起始位置、反序列化器由 SDK 固定，不接受覆盖。
 *
 * @author yuan686
 */
public final class ConsumerFactory {

    private ConsumerFactory() {
    }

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
        if (properties.getBatchSize() < 1 || properties.getBatchSize() > 1000) {
            throw new IllegalStateException(prefix + ".batch-size 应在 1 到 1000 之间，当前配置为 "
                    + properties.getBatchSize());
        }
        if (properties.getRetryBackoffMax() == null
                || properties.getRetryBackoffMax().compareTo(java.time.Duration.ofSeconds(1)) < 0) {
            throw new IllegalStateException(prefix + ".retry-backoff-max 不得小于 1 秒，"
                    + "配置过小会导致首次失败即跳过重试或持续忙等");
        }
        if (properties.getPollTimeout() == null || properties.getPollTimeout().isNegative()) {
            throw new IllegalStateException(prefix + ".poll-timeout 不能为负数，请检查消费轮询超时配置");
        }
        if (properties.getGroupId().length() > 128 || properties.getTopic().length() > 128) {
            throw new IllegalStateException(prefix + " 的 group-id 与 topic 长度不得超过 128 个字符");
        }
    }

    /** 每次调用新建一个消费者：消费者不是线程安全的。 */
    public static Supplier<Consumer<String, String>> factory(ConsumerProperties properties) {
        return () -> {
            Map<String, Object> config = new HashMap<>(properties.getKafkaProperties());
            config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.getBootstrapServers());
            config.put(ConsumerConfig.GROUP_ID_CONFIG, properties.getGroupId());
            config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
            config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, properties.getBatchSize());
            config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            return new KafkaConsumer<>(config);
        };
    }
}
