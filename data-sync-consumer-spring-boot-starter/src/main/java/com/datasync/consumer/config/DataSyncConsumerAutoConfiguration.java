package com.datasync.consumer.config;

import com.datasync.consumer.ConsumeLogCallback;
import com.datasync.consumer.DataSyncConsumers;
import com.datasync.consumer.DefaultConsumeLogCallback;
import com.datasync.consumer.MirrorDefinition;
import com.datasync.consumer.internal.ConsumerFactory;
import com.datasync.consumer.internal.SyncHealthIndicator;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.actuate.health.CompositeHealthContributor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;

/**
 * 消费端装配。引入依赖后不会自动消费，只有 {@code domains.{domain}.enabled=true} 的域才启动线程。
 * 默认按 {@code MirrorDefinition} 写镜像表；{@code writer=custom} 时改为调用该域的 {@code ChangeHandler}。
 *
 * @author yuan686
 */
@AutoConfiguration(afterName = "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration")
@EnableConfigurationProperties(DataSyncConsumerProperties.class)
public class DataSyncConsumerAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(DataSyncConsumers.class)
    public DataSyncConsumers dataSyncConsumers(DataSyncConsumerProperties properties, Environment environment,
                                               BeanFactory beans, ObjectProvider<MirrorDefinition<?>> definitions) {
        return new DataSyncConsumersFactory(properties, environment.getProperty("spring.application.name"), beans,
                ConsumerFactory::factory)
                .create(definitions.orderedStream().toList());
    }

    @Bean
    @ConditionalOnMissingBean(ConsumeLogCallback.class)
    public ConsumeLogCallback dataSyncConsumeLogCallback() {
        return new DefaultConsumeLogCallback();
    }

    @Bean("dataSync")
    @ConditionalOnMissingBean(name = "dataSync")
    @ConditionalOnProperty(prefix = DataSyncConsumerProperties.PREFIX, name = "health-enabled", havingValue = "true")
    public CompositeHealthContributor dataSyncHealthContributor(DataSyncConsumers consumers) {
        return CompositeHealthContributor.fromMap(consumers.statuses(), SyncHealthIndicator::indicator);
    }
}
