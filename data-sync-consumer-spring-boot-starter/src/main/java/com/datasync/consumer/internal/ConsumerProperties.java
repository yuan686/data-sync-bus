package com.datasync.consumer.internal;

import lombok.Data;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 消费端同步配置。本身不绑定前缀：各域 sdk 继承本类后用自己的前缀绑定。
 * 无标准值的阈值全部可配置（D-09），追平相关字段是本仓库业务特定设计（D-08）。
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
    /** 本仓库业务特定设计，非业界标准（D-08）。 */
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
