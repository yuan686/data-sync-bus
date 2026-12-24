package com.datasync.consumer.config;

import com.datasync.common.DomainKey;
import com.datasync.common.PayloadMode;
import com.datasync.consumer.internal.ConsumerProperties;
import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.util.StringUtils;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/** 消费端配置：公共项只写一次，各域只写差异。 */
@Data
@ConfigurationProperties(prefix = DataSyncConsumerProperties.PREFIX)
public class DataSyncConsumerProperties {

    public static final String PREFIX = "data-sync.consumer";

    private String bootstrapServers;
    private Map<String, String> kafkaProperties = new LinkedHashMap<>();
    private int batchSize = 500;
    private Duration retryBackoffMax = Duration.ofSeconds(30);
    private int alertAfterFailures = 5;
    /** 注册健康检查项 dataSync，追平前为 DOWN。 */
    private boolean healthEnabled = false;
    /** 键为数据域。 */
    private Map<String, Domain> domains = new LinkedHashMap<>();

    @Data
    public static class Domain {
        private boolean enabled = false;
        private String topic;
        /** 默认 {@code {spring.application.name}.{domain}}，不同服务不得共用。 */
        private String groupId;
        /** 覆盖镜像表定义里的默认表名。 */
        private String table;
        /** 数据源 Bean 名，默认主数据源。 */
        private String dataSource;
        /** 启动时建表并补齐缺失的列和索引，不删表、不删列、不改已有列。 */
        private boolean schemaUpdate = true;
        /** 重建镜像表后置 true，追平后改回。 */
        private boolean rebuild = false;
        /** PAYLOAD 或 ID，须与该域生产一致。 */
        private String payloadMode = "PAYLOAD";
    }

    /** 合并公共项与域配置，得到内核使用的配置。 */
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
