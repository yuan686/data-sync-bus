package com.datasync.consumer;

import com.datasync.common.BusConstants;
import com.datasync.common.PayloadMode;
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
    /** 没有已提交位点时从哪里开始，只允许 earliest 或 latest。 */
    private String autoOffsetReset = "earliest";
    private int batchSize = BusConstants.CHUNK_SIZE;

    /** 单条记录允许的最大处理尝试次数；耗尽后暂停分区，不跳过。 */
    private int maxAttempts = BusConstants.DEFAULT_MAX_ATTEMPTS;
    /** 单次退避的上限，只控制等待时长，不决定尝试次数。 */
    private Duration retryBackoffMax = Duration.ofSeconds(30);
    private int alertAfterFailures = 5;
    /** 同一消费组内本实例启动的 Kafka 消费者数，每个消费者独占其分配到的分区。 */
    private int concurrency = 1;
    /** 本仓库业务特定设计，非业界标准。 */
    private boolean rebuild = false;
    private PayloadMode payloadMode = PayloadMode.PAYLOAD;
    private Duration pollTimeout = Duration.ofMillis(100);
    private Map<String, String> kafkaProperties = new LinkedHashMap<>();
    private Health health = new Health();

    @Data
    public static class Health {
        private boolean enabled = false;
    }
}
