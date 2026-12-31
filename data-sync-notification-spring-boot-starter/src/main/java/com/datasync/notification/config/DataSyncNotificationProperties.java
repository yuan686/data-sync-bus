package com.datasync.notification.config;

import com.datasync.common.support.BusConstants;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * 可靠通知配置，前缀 {@code data-sync.notification}。依赖加入后只有注册了
 * {@link com.datasync.notification.handler.NotificationHandler} 才启动消费。
 *
 * @author yuan686
 */
@Data
@ConfigurationProperties(prefix = DataSyncNotificationProperties.PREFIX)
public class DataSyncNotificationProperties {

    public static final String PREFIX = "data-sync.notification";

    /** Kafka 地址。与 data-sync.consumer 同时使用时为空会沿用其 bootstrap-servers。 */
    private String bootstrapServers;
    /** 用于持久化收件箱与通知意图的 DataSource Bean 名，默认要求唯一数据源。 */
    private String dataSource;
    /** 启动时创建本模块缺失的表，不删除、不修改已有列。默认 true；生产建议由版本化脚本管理。 */
    private boolean schemaUpdate = true;
    /** 单次拉取条数，最终每个事件单独事务接受。默认 100。 */
    private int batchSize = 100;
    /** 单条失败事件的最大尝试次数，耗尽后暂停分区。默认 8。 */
    private int maxAttempts = BusConstants.DEFAULT_MAX_ATTEMPTS;
    /** 单次退避上限。默认 30 秒。 */
    private Duration retryBackoffMax = Duration.ofSeconds(30);
    /** 连续失败告警阈值。默认 5。 */
    private int alertAfterFailures = 5;
    /** 是否把 source=REPUBLISH 或 op=SNAPSHOT 的全量回填交给处理器。默认 false，只登记已跳过。 */
    private boolean includeBackfill = false;
    /** 按订阅名覆盖 topic、消费组与起始位置。 */
    private Map<String, Subscription> subscriptions = new LinkedHashMap<>();
    /** 外部通知执行器。 */
    private Dispatch dispatch = new Dispatch();

    /**
     * 单个通知订阅的覆盖项。
     */
    @Data
    public static class Subscription {
        private boolean enabled = true;
        /** 默认 bus.v1.{domain}。 */
        private String topic;
        /** 默认 {spring.application.name}.notification.{name}。 */
        private String groupId;
        /** 新消费组的起始位置，只支持 earliest 或 latest。默认 latest，避免首次订阅群发历史。 */
        private String autoOffsetReset = "latest";
        /** 覆盖公共 include-backfill。 */
        private Boolean includeBackfill;
    }

    /**
     * 通知意图执行设置。执行器只发送已提交的意图，不参与业务事务。
     */
    @Data
    public static class Dispatch {
        /** 启动执行器。没有注册 NotificationSender 时不会启动。 */
        private boolean enabled = true;
        /** 并发发送线程数，1~64。默认 1。 */
        private int threads = 1;
        /** 单轮批量领取的通知意图上限；一轮内共享一次反连接查询，逐条 CAS 抢占。默认 16。 */
        private int batchSize = 16;
        /** 空闲轮询间隔。默认 1 秒。 */
        private Duration pollInterval = Duration.ofSeconds(1);
        /** 发送租约，必须大于渠道调用超时。默认 2 分钟。 */
        private Duration lease = Duration.ofMinutes(2);
        /** 一次发送失败后的连续尝试次数上限。默认 8。 */
        private int maxAttempts = BusConstants.DEFAULT_MAX_ATTEMPTS;
        /** 可重试失败的基础退避。默认 1 秒。 */
        private Duration retryBaseDelay = Duration.ofSeconds(1);
        /** 可重试失败的最大退避。默认 5 分钟。 */
        private Duration retryMaxDelay = Duration.ofMinutes(5);
    }
}
