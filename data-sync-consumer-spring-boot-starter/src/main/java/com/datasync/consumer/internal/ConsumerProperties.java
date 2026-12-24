package com.datasync.consumer.internal;

import lombok.Data;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 消费内核使用的已解析配置。不直接绑定配置前缀，由 {@code DataSyncConsumerProperties} 合并后填入。
 * 无标准值的阈值全部可配置，追平相关字段是本仓库业务特定设计。
 *
 * @author yuan686
 */
@Data
public class ConsumerProperties {

    private boolean enabled = false;
    private String bootstrapServers;
    private String topic;
    private String groupId;
    private String domain;
    private int batchSize = 500;

    private Duration retryBackoffMax = Duration.ofSeconds(30);
    private int alertAfterFailures = 5;
    /** 本仓库业务特定设计，非业界标准。 */
    private boolean rebuild = false;
    private com.datasync.common.PayloadMode payloadMode = com.datasync.common.PayloadMode.PAYLOAD;
    private Duration pollTimeout = Duration.ofMillis(100);
    private Map<String, String> kafkaProperties = new LinkedHashMap<>();
    private Health health = new Health();

    @Data
    public static class Health {
        private boolean enabled = false;
    }
}
