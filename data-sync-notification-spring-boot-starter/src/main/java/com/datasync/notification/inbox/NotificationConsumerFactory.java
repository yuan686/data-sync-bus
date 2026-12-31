package com.datasync.notification.inbox;

import com.datasync.common.domain.DomainKey;
import com.datasync.common.envelope.EnvelopeCodec;
import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.common.support.BusConstants;
import com.datasync.consumer.change.Change;
import com.datasync.consumer.change.DefaultConsumeLogCallback;
import com.datasync.consumer.config.DataSyncConsumerProperties;
import com.datasync.consumer.monitoring.SyncMeters;
import com.datasync.consumer.monitoring.SyncMetrics;
import com.datasync.consumer.monitoring.SyncStatus;
import com.datasync.consumer.runtime.ConsumerFactory;
import com.datasync.consumer.runtime.ConsumerProperties;
import com.datasync.consumer.runtime.ConsumerWorker;
import com.datasync.notification.config.DataSyncNotificationProperties;
import com.datasync.notification.handler.NotificationEventInterceptor;
import com.datasync.notification.handler.NotificationHandler;
import com.datasync.notification.handler.NotificationSubscription;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.util.StringUtils;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * 将通知处理器映射为独立消费组。解析只接受完整 PAYLOAD，不读取 ID 模式信封。
 */
public final class NotificationConsumerFactory {

    private NotificationConsumerFactory() {
    }

    /**
     * 按配置创建通知消费端入口并校验通知处理器定义
     * @param properties 配置属性
     * @param applicationName 应用名称
     * @param registry 注册表或指标注册表
     */
    /**
     * 按配置创建通知消费端入口并校验通知处理器定义
     * @param properties 配置属性
     * @param applicationName 应用名称
     * @param registry 注册表或指标注册表
     * @param interceptors 事件拦截器责任链，按给定顺序执行；可为空列表
     */
    public static NotificationConsumers create(DataSyncNotificationProperties properties, String applicationName,
                                            DataSyncConsumerProperties consumerProperties, NotificationInboxStore store,
                                            List<? extends NotificationHandler<?>> handlers, boolean externalEnabled,
                                            MeterRegistry registry, List<NotificationEventInterceptor> interceptors) {
        Map<String, NotificationHandler<?>> indexed = index(handlers);
        Set<String> configured = new HashSet<>(properties.getSubscriptions().keySet());
        configured.removeAll(indexed.keySet());
        if (!configured.isEmpty()) {
            throw new IllegalStateException("data-sync.notification.subscriptions 包含未注册的处理器：" + configured);
        }
        List<NotificationConsumers.ConsumerHandle> workers = new ArrayList<>();
        Map<String, String> groupOwners = new LinkedHashMap<>();
        for (NotificationHandler<?> raw : handlers) {
            DataSyncNotificationProperties.Subscription config = properties.getSubscriptions().getOrDefault(
                    raw.subscription().name(), new DataSyncNotificationProperties.Subscription());
            if (!config.isEnabled()) {
                continue;
            }
            workers.add(worker(raw, config, properties, applicationName, consumerProperties, store,
                    externalEnabled, registry, groupOwners, interceptors));
        }
        return new NotificationConsumers(workers);
    }

    private static Map<String, NotificationHandler<?>> index(List<? extends NotificationHandler<?>> handlers) {
        Map<String, NotificationHandler<?>> indexed = new LinkedHashMap<>();
        for (NotificationHandler<?> handler : handlers) {
            String name = handler.subscription().name();
            if (indexed.putIfAbsent(name, handler) != null) {
                throw new IllegalStateException("通知订阅名重复：" + name);
            }
        }
        return indexed;
    }

    private static <P> NotificationConsumers.ConsumerHandle worker(
            NotificationHandler<P> raw, DataSyncNotificationProperties.Subscription config,
            DataSyncNotificationProperties properties, String applicationName,
            DataSyncConsumerProperties consumerProperties, NotificationInboxStore store,
            boolean externalEnabled, MeterRegistry registry, Map<String, String> groupOwners,
            List<NotificationEventInterceptor> interceptors) {
        NotificationSubscription<P> subscription = raw.subscription();
        DomainKey<P> domain = subscription.domain();
        ConsumerProperties consumer = new ConsumerProperties();
        consumer.setDomain(domain.name());
        consumer.setEnabled(true);
        consumer.setBootstrapServers(StringUtils.hasText(properties.getBootstrapServers())
                ? properties.getBootstrapServers() : consumerProperties.getBootstrapServers());
        consumer.setKafkaProperties(consumerProperties.kafkaPropertiesFor(domain.name()));
        consumer.setTopic(StringUtils.hasText(config.getTopic())
                ? config.getTopic() : DomainKey.defaultTopic(domain.name()));
        consumer.setGroupId(StringUtils.hasText(config.getGroupId()) ? config.getGroupId()
                : (StringUtils.hasText(applicationName)
                ? applicationName + ".notification." + subscription.name() : null));
        consumer.setBatchSize(properties.getBatchSize());
        consumer.setMaxAttempts(properties.getMaxAttempts());
        consumer.setRetryBackoffMax(properties.getRetryBackoffMax());
        consumer.setAlertAfterFailures(properties.getAlertAfterFailures());
        consumer.setAutoOffsetReset(config.getAutoOffsetReset());
        String prefix = DataSyncNotificationProperties.PREFIX + ".subscriptions." + subscription.name();
        ConsumerFactory.validate(consumer, prefix);
        String groupIdentity = consumer.getBootstrapServers() + "\n" + consumer.getTopic() + "\n"
                + consumer.getGroupId();
        String previous = groupOwners.putIfAbsent(groupIdentity, subscription.name());
        if (previous != null) {
            throw new IllegalStateException("通知订阅 " + previous + " 与 " + subscription.name()
                    + " 不能共用 Kafka 消费组、topic 和地址，否则分区会被瓜分并漏处理事件；"
                    + "请为每个订阅配置独立的 group-id");
        }
        boolean includeBackfill = config.getIncludeBackfill() == null
                ? properties.isIncludeBackfill() : config.getIncludeBackfill();
        NotificationEventProcessor<P> processor = new NotificationEventProcessor<>(store, raw, includeBackfill,
                externalEnabled, interceptors);
        Class<P> type = domain.payloadType();
        SyncStatus status = new SyncStatus();
        SyncMetrics metrics = registry == null ? SyncMetrics.NOOP
                : SyncMeters.register(registry, DataSyncNotificationProperties.PREFIX + "." + subscription.name(), status);
        ConsumerWorker worker = new ConsumerWorker(consumer, "可靠通知 " + subscription.name(),
                ConsumerFactory.factory(consumer), json -> parse(json, consumer, type, raw), processor, status,
                metrics, new DefaultConsumeLogCallback());
        return new NotificationConsumers.ConsumerHandle(subscription.name(), worker, status);
    }

    private static <P> Change<P> parse(String json, ConsumerProperties config, Class<P> type,
                                       NotificationHandler<P> handler) {
        MessageEnvelope<P> envelope = EnvelopeCodec.read(json, type);
        if (!config.getDomain().equals(envelope.getDomain())) {
            throw new IllegalArgumentException("消息数据域与通知订阅不一致，期望="
                    + config.getDomain() + "，实际=" + envelope.getDomain());
        }
        Integer schemaVersion = envelope.getSchemaVersion();
        if (schemaVersion != null && schemaVersion >= MessageEnvelope.SCHEMA_VERSION_ID) {
            throw new IllegalArgumentException("可靠通知只接受 PAYLOAD 信封，实际 schemaVersion=" + schemaVersion);
        }
        return Change.of(envelope, () -> EnvelopeCodec.readEmptyPayload(type),
                payload -> handler.isDeleted(payload) ? BusConstants.DELETED : BusConstants.NOT_DELETED);
    }
}
