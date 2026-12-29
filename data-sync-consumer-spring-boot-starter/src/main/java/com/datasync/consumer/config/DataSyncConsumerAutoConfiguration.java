package com.datasync.consumer.config;

import com.datasync.consumer.change.ConsumeLogCallback;
import com.datasync.consumer.change.DefaultConsumeLogCallback;
import com.datasync.consumer.mirror.MirrorDefinition;
import com.datasync.consumer.monitoring.SyncHealthIndicator;
import com.datasync.consumer.runtime.ConsumerFactory;
import com.datasync.consumer.runtime.DataSyncConsumers;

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
 * 默认按 {@code MirrorDefinition} 写镜像表；只注册 {@code ChangeHandler} 时改为自定义处理、不写镜像表。
 *
 * @author yuan686
 */
@AutoConfiguration(afterName = "org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration")
@EnableConfigurationProperties(DataSyncConsumerProperties.class)
public class DataSyncConsumerAutoConfiguration {

    private static final String APPLICATION_NAME_PROPERTY = "spring.application.name";
    private static final String HEALTH_BEAN_NAME = "dataSync";
    private static final String HEALTH_ENABLED_PROPERTY = "health-enabled";

    /**
     * 创建消费端统一入口并装配各数据域的消费者实例
     * @param properties 配置属性
     * @param environment Spring 环境
     * @param beans Spring BeanFactory
     */
    @Bean
    @ConditionalOnMissingBean(DataSyncConsumers.class)
    public DataSyncConsumers dataSyncConsumers(DataSyncConsumerProperties properties, Environment environment,
                                               BeanFactory beans, ObjectProvider<MirrorDefinition<?>> definitions) {
        return new DataSyncConsumersFactory(properties, environment.getProperty(APPLICATION_NAME_PROPERTY), beans,
                ConsumerFactory::factory)
                .create(definitions.orderedStream().toList());
    }

    /**
     * 提供默认消费日志回调 Bean
     * @return 默认消费日志回调
     */
    @Bean
    @ConditionalOnMissingBean(ConsumeLogCallback.class)
    public ConsumeLogCallback dataSyncConsumeLogCallback() {
        return new DefaultConsumeLogCallback();
    }

    /**
     * 装配消费端健康检查贡献者
     * @return 消费端健康检查贡献者
     */
    @Bean(HEALTH_BEAN_NAME)
    @ConditionalOnMissingBean(name = HEALTH_BEAN_NAME)
    @ConditionalOnProperty(prefix = DataSyncConsumerProperties.PREFIX, name = HEALTH_ENABLED_PROPERTY,
            havingValue = "true")
    public CompositeHealthContributor dataSyncHealthContributor(DataSyncConsumers consumers) {
        return CompositeHealthContributor.fromMap(consumers.statuses(), SyncHealthIndicator::indicator);
    }
}
