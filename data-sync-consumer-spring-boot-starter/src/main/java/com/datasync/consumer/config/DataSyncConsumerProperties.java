package com.datasync.consumer.config;

import com.datasync.common.PayloadMode;
import com.datasync.consumer.internal.ConsumerProperties;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 消费端配置，前缀 {@code data-sync.consumer}。公共项只写一次，各域只写差异。
 *
 * <p>引入依赖后不会自动消费，只有 {@code domains.{domain}.enabled=true} 的域才启动消费线程。
 * 生产端 ID 模式投递的仍是完整快照，消费端保持默认 {@code PAYLOAD} 即可。</p>
 *
 * @author yuan686
 */
@Data
@ConfigurationProperties(prefix = DataSyncConsumerProperties.PREFIX)
public class DataSyncConsumerProperties {

    /** 配置前缀。 */
    public static final String PREFIX = "data-sync.consumer";

    /** Kafka 地址，必填。 */
    private String bootstrapServers;
    /** 追加 Kafka Consumer 原生配置。提交方式、起始位点、反序列化器与 {@code max.poll.records} 由 starter 固定。 */
    private Map<String, String> kafkaProperties = new LinkedHashMap<>();
    /** 单批拉取条数，1~1000。默认 500。 */
    private int batchSize = 500;
    /** 失败退避上限，不得小于 1 秒。默认 30 秒。 */
    private Duration retryBackoffMax = Duration.ofSeconds(30);
    /** 连续失败告警阈值。默认 5。 */
    private int alertAfterFailures = 5;
    /** 是否注册名为 {@code dataSync} 的健康检查项。追平前为 DOWN。默认 {@code false}。 */
    private boolean healthEnabled = false;
    /** 按数据域配置。域名含下划线时 YAML 键需写成 {@code "[a_b]"}。 */
    private Map<String, Domain> domains = new LinkedHashMap<>();

    /** 单个消费域的差异配置。 */
    @Data
    public static class Domain {
        /** 是否开启该域消费。默认 {@code false}。 */
        private boolean enabled = false;
        /** 订阅 topic。默认 {@code bus.v1.{domain}}。长度不超过 128。 */
        private String topic;
        /** 消费组。默认 {@code {spring.application.name}.{domain}}，不同服务不得共用。长度不超过 128。 */
        private String groupId;
        /** 覆盖 {@code MirrorDefinition} 的默认表名，可带库名 {@code db.table}。 */
        private String table;
        /** 数据源 Bean 名。默认主数据源。 */
        private String dataSource;
        /**
         * 消费处理方式。默认 {@code jdbc}：有 {@code MirrorDefinition} 时写镜像表。
         * 未注册镜像定义但注册了该域 {@code ChangeHandler} 时，即使保持默认也会走自定义处理。
         * {@code custom}：明确不写镜像表，必须注册该域的 {@code ChangeHandler}。
         */
        private String writer = "jdbc";
        /** 启动时建表并补齐缺失的列和索引，不删表、不删列、不改已有列。默认 {@code true}。仅 {@code writer=jdbc} 生效。 */
        private boolean schemaUpdate = true;
        /** 重建镜像表后置 {@code true}，追平后改回 {@code false}。默认 {@code false}。 */
        private boolean rebuild = false;
        /**
         * 消费侧解析模式。默认 {@code PAYLOAD}，直接使用 Kafka 中的完整快照。
         * 仅当消息 {@code schemaVersion=3} 且由消费端自行回查时才设为 {@code ID}，并须提供 {@code SnapshotLoader}。
         * 当前生产端 starter 投递的信封固定为 {@code schemaVersion=2}，接入时保持默认即可。
         */
        private String payloadMode = "PAYLOAD";
    }

    /**
     * 合并公共项与域配置，得到内核使用的配置。
     *
     * @param name            数据域
     * @param applicationName {@code spring.application.name}，用于推导默认消费组
     * @return 该域解析后的消费配置
     */
    ConsumerProperties resolve(String name, String applicationName) {
        Domain domain = domains.get(name);
        ConsumerProperties resolved = new ConsumerProperties();
        resolved.setEnabled(true);
        resolved.setDomain(name);
        resolved.setBootstrapServers(bootstrapServers);
        resolved.setKafkaProperties(kafkaProperties);
        resolved.setBatchSize(batchSize);
        resolved.setRetryBackoffMax(retryBackoffMax);
        resolved.setAlertAfterFailures(alertAfterFailures);
        resolved.setRebuild(domain.isRebuild());
        PayloadMode mode = PayloadMode.parse(domain.getPayloadMode());
        resolved.setPayloadMode(mode);
        resolved.setTopic(StringUtils.hasText(domain.getTopic()) ? domain.getTopic() : mode.defaultTopic(name));
        if (StringUtils.hasText(domain.getGroupId())) {
            resolved.setGroupId(domain.getGroupId());
        } else if (StringUtils.hasText(applicationName)) {
            resolved.setGroupId(applicationName + "." + name);
        }
        return resolved;
    }
}
