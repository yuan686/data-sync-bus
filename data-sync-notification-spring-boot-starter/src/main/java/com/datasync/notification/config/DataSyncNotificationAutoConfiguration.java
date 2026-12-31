package com.datasync.notification.config;

import com.datasync.common.support.BusConstants;
import com.datasync.consumer.config.DataSyncConsumerProperties;
import com.datasync.notification.delivery.MonitoringNotificationSender;
import com.datasync.notification.delivery.NotificationIntentDispatcher;
import com.datasync.notification.delivery.NotificationIntentStore;
import com.datasync.notification.delivery.NotificationSender;
import com.datasync.notification.delivery.NotificationSenderLoader;
import com.datasync.notification.handler.NotificationEventInterceptor;
import com.datasync.notification.handler.NotificationHandler;
import com.datasync.notification.inbox.NotificationConsumerFactory;
import com.datasync.notification.inbox.NotificationConsumers;
import com.datasync.notification.inbox.NotificationInboxStore;
import com.datasync.notification.inbox.NotificationSchema;
import com.datasync.notification.runtime.NotificationRuntime;
import com.datasync.notification.runtime.NotificationService;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

import javax.sql.DataSource;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * 可靠通知自动装配。只在注册 {@link NotificationHandler} 后读取数据源、建表并启动消费。
 *
 * @author yuan686
 */
@AutoConfiguration(afterName = {
        "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration",
        "com.datasync.consumer.config.DataSyncConsumerAutoConfiguration"
})
@EnableConfigurationProperties(DataSyncNotificationProperties.class)
@ConditionalOnProperty(prefix = DataSyncNotificationProperties.PREFIX, name = "enabled", havingValue = "true",
        matchIfMissing = true)
@ConditionalOnBean(NotificationHandler.class)
public class DataSyncNotificationAutoConfiguration {

    private static final String APPLICATION_NAME_PROPERTY = "spring.application.name";
    private static final int MIN_POLL_INTERVAL_MS = 10;
    private static final int MIN_LEASE_MS = 1;
    private static final long MAX_DURATION_MS = 86_400_000L;

    /**
     * 创建通知运行时并装配通知消费与发送执行器
     * @param properties 配置属性
     * @param environment Spring 环境
     * @param beans Spring BeanFactory
     */
    @Bean
    @ConditionalOnMissingBean
    public NotificationRuntime notificationRuntime(
            DataSyncNotificationProperties properties, DataSyncConsumerProperties consumerProperties,
            Environment environment,
            BeanFactory beans, ObjectProvider<NotificationHandler<?>> handlers,
            ObjectProvider<NotificationSender> senders,
            ObjectProvider<NotificationEventInterceptor> interceptors,
            ObjectProvider<MeterRegistry> meters) {
        List<? extends NotificationHandler<?>> notificationHandlers = handlers.orderedStream().toList();
        MeterRegistry registry = meters.getIfAvailable();
        List<NotificationSender> notificationSenders = decorateSenders(mergeSenders(senders.orderedStream().toList()),
                registry);
        validate(properties);
        DataSource dataSource = dataSource(properties, beans);
        boolean external = properties.getDispatch().isEnabled() && !notificationSenders.isEmpty();
        if (properties.isSchemaUpdate()) {
            NotificationSchema.update(dataSource, true, external);
        }
        NotificationInboxStore notificationStore = new NotificationInboxStore(dataSource);
        NotificationConsumers notificationConsumers = NotificationConsumerFactory.create(properties,
                environment.getProperty(APPLICATION_NAME_PROPERTY), consumerProperties, notificationStore,
                notificationHandlers, external, registry, interceptors.orderedStream().toList());
        if (!external) {
            return new NotificationRuntime(notificationConsumers, null, null);
        }
        NotificationIntentStore intentStore = new NotificationIntentStore(dataSource);
        NotificationIntentDispatcher dispatcher = new NotificationIntentDispatcher(properties.getDispatch(), intentStore,
                notificationSenders);
        return new NotificationRuntime(notificationConsumers, dispatcher, new NotificationService(intentStore));
    }

    /**
     * 合并 Spring Bean 与 SPI 注册的渠道适配器：渠道名重复时 Spring Bean 优先，
     * SPI 实现只在渠道未注册时生效。
     */
    private static List<NotificationSender> mergeSenders(List<NotificationSender> springSenders) {
        Set<String> registered = springSenders.stream().map(NotificationSender::channel)
                .collect(Collectors.toSet());
        List<NotificationSender> merged = new ArrayList<>(springSenders);
        for (NotificationSender spiSender : NotificationSenderLoader.load()) {
            if (spiSender.channel() != null && registered.add(spiSender.channel())) {
                merged.add(spiSender);
            }
        }
        return merged;
    }

    /** 有指标注册表时为每个渠道适配器套上指标装饰器，装饰不改变渠道语义。 */
    private static List<NotificationSender> decorateSenders(List<NotificationSender> senders, MeterRegistry registry) {
        if (registry == null) {
            return senders;
        }
        return senders.stream().map(sender -> sender instanceof MonitoringNotificationSender ? sender
                : new MonitoringNotificationSender(sender, registry)).toList();
    }

    private static DataSource dataSource(DataSyncNotificationProperties properties, BeanFactory beans) {
        if (StringUtils.hasText(properties.getDataSource())) {
            return beans.getBean(properties.getDataSource(), DataSource.class);
        }
        List<DataSource> candidates = beans.getBeanProvider(DataSource.class).orderedStream().toList();
        if (candidates.size() != 1) {
            throw new IllegalStateException("可靠通知需要一个 DataSource，请配置 "
                    + DataSyncNotificationProperties.PREFIX + ".data-source 指定 Bean 名");
        }
        return candidates.get(0);
    }

    private static void validate(DataSyncNotificationProperties properties) {
        String prefix = DataSyncNotificationProperties.PREFIX;
        DataSyncNotificationProperties.Dispatch dispatch = properties.getDispatch();
        if (properties.getBatchSize() < 1 || properties.getBatchSize() > BusConstants.MAX_BATCH_SIZE) {
            throw new IllegalStateException(prefix + ".batch-size 应在 1 到 " + BusConstants.MAX_BATCH_SIZE + " 之间");
        }
        if (dispatch.getThreads() < 1 || dispatch.getThreads() > BusConstants.MAX_CONCURRENCY) {
            throw new IllegalStateException(prefix + ".dispatch.threads 应在 1 到 "
                    + BusConstants.MAX_CONCURRENCY + " 之间");
        }
        if (dispatch.getBatchSize() < 1 || dispatch.getBatchSize() > BusConstants.MAX_BATCH_SIZE) {
            throw new IllegalStateException(prefix + ".dispatch.batch-size 应在 1 到 "
                    + BusConstants.MAX_BATCH_SIZE + " 之间");
        }
        if (dispatch.getMaxAttempts() < 1 || dispatch.getMaxAttempts() > BusConstants.MAX_ATTEMPTS) {
            throw new IllegalStateException(prefix + ".dispatch.max-attempts 应在 1 到 "
                    + BusConstants.MAX_ATTEMPTS + " 之间");
        }
        if (dispatch.getPollInterval() == null || dispatch.getPollInterval().toMillis() < MIN_POLL_INTERVAL_MS) {
            throw new IllegalStateException(prefix + ".dispatch.poll-interval 不得小于 " + MIN_POLL_INTERVAL_MS
                    + " 毫秒");
        }
        if (dispatch.getLease() == null || dispatch.getLease().toMillis() < MIN_LEASE_MS) {
            throw new IllegalStateException(prefix + ".dispatch.lease 不得小于 " + MIN_LEASE_MS + " 毫秒");
        }
        if (dispatch.getLease().toMillis() > MAX_DURATION_MS) {
            throw new IllegalStateException(prefix + ".dispatch.lease 不得超过 1 天");
        }
        if (dispatch.getRetryBaseDelay() == null || dispatch.getRetryBaseDelay().isNegative()
                || dispatch.getRetryMaxDelay() == null
                || dispatch.getRetryMaxDelay().compareTo(dispatch.getRetryBaseDelay()) < 0) {
            throw new IllegalStateException(prefix + ".dispatch 的退避配置不合法");
        }
        if (dispatch.getRetryMaxDelay().toMillis() > MAX_DURATION_MS) {
            throw new IllegalStateException(prefix + ".dispatch.retry-max-delay 不得超过 1 天");
        }
    }
}
