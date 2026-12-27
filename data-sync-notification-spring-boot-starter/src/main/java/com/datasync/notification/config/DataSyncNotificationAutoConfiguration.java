package com.datasync.notification.config;

import com.datasync.consumer.config.DataSyncConsumerProperties;
import com.datasync.notification.NotificationRuntime;
import com.datasync.notification.NotificationSender;
import com.datasync.notification.NotificationService;
import com.datasync.notification.NotificationHandler;
import com.datasync.notification.internal.NotificationIntentDispatcher;
import com.datasync.notification.internal.NotificationIntentStore;
import com.datasync.notification.internal.NotificationConsumerFactory;
import com.datasync.notification.internal.NotificationConsumers;
import com.datasync.notification.internal.NotificationSchema;
import com.datasync.notification.internal.NotificationInboxStore;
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
import java.util.List;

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

    @Bean
    @ConditionalOnMissingBean
    public NotificationRuntime notificationRuntime(
            DataSyncNotificationProperties properties, DataSyncConsumerProperties consumerProperties,
            Environment environment,
            BeanFactory beans, ObjectProvider<NotificationHandler<?>> handlers,
            ObjectProvider<NotificationSender> senders, ObjectProvider<MeterRegistry> meters) {
        List<? extends NotificationHandler<?>> notificationHandlers = handlers.orderedStream().toList();
        List<NotificationSender> notificationSenders = senders.orderedStream().toList();
        validate(properties);
        DataSource dataSource = dataSource(properties, beans);
        boolean external = properties.getDispatch().isEnabled() && !notificationSenders.isEmpty();
        if (properties.isSchemaUpdate()) {
            NotificationSchema.update(dataSource, true, external);
        }
        NotificationInboxStore notificationStore = new NotificationInboxStore(dataSource);
        NotificationConsumers notificationConsumers = NotificationConsumerFactory.create(properties,
                environment.getProperty("spring.application.name"), consumerProperties, notificationStore,
                notificationHandlers, external, meters.getIfAvailable());
        if (!external) {
            return new NotificationRuntime(notificationConsumers, null, null);
        }
        NotificationIntentStore intentStore = new NotificationIntentStore(dataSource);
        NotificationIntentDispatcher dispatcher = new NotificationIntentDispatcher(properties.getDispatch(), intentStore,
                notificationSenders);
        return new NotificationRuntime(notificationConsumers, dispatcher, new NotificationService(intentStore));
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
        DataSyncNotificationProperties.Dispatch dispatch = properties.getDispatch();
        if (properties.getBatchSize() < 1 || properties.getBatchSize() > 1000) {
            throw new IllegalStateException("data-sync.notification.batch-size 应在 1 到 1000 之间");
        }
        if (dispatch.getThreads() < 1 || dispatch.getThreads() > 64) {
            throw new IllegalStateException("data-sync.notification.dispatch.threads 应在 1 到 64 之间");
        }
        if (dispatch.getMaxAttempts() < 1 || dispatch.getMaxAttempts() > 100) {
            throw new IllegalStateException("data-sync.notification.dispatch.max-attempts 应在 1 到 100 之间");
        }
        if (dispatch.getPollInterval() == null || dispatch.getPollInterval().toMillis() < 10) {
            throw new IllegalStateException("data-sync.notification.dispatch.poll-interval 不得小于 10 毫秒");
        }
        if (dispatch.getLease() == null || dispatch.getLease().toMillis() < 1) {
            throw new IllegalStateException("data-sync.notification.dispatch.lease 不得小于 1 毫秒");
        }
        if (dispatch.getRetryBaseDelay() == null || dispatch.getRetryBaseDelay().isNegative()
                || dispatch.getRetryMaxDelay() == null
                || dispatch.getRetryMaxDelay().compareTo(dispatch.getRetryBaseDelay()) < 0) {
            throw new IllegalStateException("data-sync.notification.dispatch 的退避配置不合法");
        }
    }
}
