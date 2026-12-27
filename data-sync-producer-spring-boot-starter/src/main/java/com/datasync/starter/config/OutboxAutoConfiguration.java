package com.datasync.starter.config;

import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.domain.DomainGuard;
import com.datasync.starter.domain.DomainRegistry;
import com.datasync.starter.mapper.AggregateVersionMapper;
import com.datasync.starter.mapper.DeadLetterMapper;
import com.datasync.starter.mapper.OutboxMapper;
import com.datasync.starter.republish.RepublishMapper;
import com.datasync.starter.outbox.ChangePublisher;
import com.datasync.starter.outbox.ChangeRecorder;
import com.datasync.starter.outbox.BusinessEventPublisher;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.outbox.OutboxWriter;
import com.datasync.starter.republish.RealtimeOverrideTracker;
import com.datasync.starter.support.SnowflakeIdGenerator;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.kafka.clients.producer.Producer;
import org.mybatis.spring.SqlSessionFactoryBean;
import org.mybatis.spring.SqlSessionTemplate;
import org.mybatis.spring.mapper.MapperScannerConfigurer;
import org.redisson.api.RedissonClient;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionOutcome;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.SpringBootCondition;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.context.annotation.Conditional;
import org.springframework.core.env.Environment;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.StringUtils;

import javax.sql.DataSource;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * outbox 写入与按域运行时装配。{@code bus.outbox.enabled=true} 或 {@code bus.enabled=true} 时生效。
 * Relay 通过 Redisson 分片锁竞争分片归属。仅写入 outbox 时可不配置 Redisson。
 *
 * @author yuan686
 */
@AutoConfiguration(afterName = {
        "org.springframework.boot.autoconfigure.data.redis.RedisAutoConfiguration",
        "org.redisson.spring.starter.RedissonAutoConfiguration",
        "org.redisson.spring.starter.RedissonAutoConfigurationV2"
})
@ConditionalOnExpression("${bus.enabled:false} or ${bus.outbox.enabled:false}")
@EnableConfigurationProperties(SyncProperties.class)
public class OutboxAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(SnowflakeIdGenerator.class)
    public SnowflakeIdGenerator snowflakeIdGenerator(SyncProperties properties) {
        Integer workerId = properties.getPublisher().getWorkerId();
        return workerId == null ? new SnowflakeIdGenerator() : new SnowflakeIdGenerator(workerId);
    }

    /** starter 自带 Mapper 自动扫描，接入方无需额外 @MapperScan。 */
    @Bean
    @Conditional(DefaultDataSourceCondition.class)
    public MapperScannerConfigurer busMapperScannerConfigurer() {
        MapperScannerConfigurer scanner = new MapperScannerConfigurer();
        scanner.setBasePackage("com.datasync.starter.mapper,com.datasync.starter.republish");
        return scanner;
    }

    @Bean
    public MapperXmlRegistrar mapperXmlRegistrar(BeanFactory beans, SyncProperties properties) {
        SqlSessionFactory factory = StringUtils.hasText(properties.getDatasourceBean())
                ? beans.getBean("busSqlSessionFactory", SqlSessionFactory.class)
                : beans.getBean(SqlSessionFactory.class);
        return new MapperXmlRegistrar(factory);
    }

    /** 供域工厂创建的非 Bean 组件显式划定事务边界。 */
    @Bean
    @Conditional(DefaultDataSourceCondition.class)
    @ConditionalOnMissingBean(TransactionTemplate.class)
    public TransactionTemplate busTransactionTemplate(PlatformTransactionManager transactionManager) {
        return new TransactionTemplate(transactionManager);
    }

    /**
     * 显式绑定数据源时，Starter 自建会话工厂，不依赖接入方的全局 MyBatis 配置或只读主库。
     * Mapper 与 XML 一次注册完成，后续 {@link MapperXmlRegistrar} 仍可复用。
     */
    @Bean
    @Conditional(BoundDataSourceCondition.class)
    public SqlSessionFactory busSqlSessionFactory(SyncProperties properties, BeanFactory beans) throws Exception {
        SqlSessionFactoryBean factory = new SqlSessionFactoryBean();
        factory.setDataSource(boundDataSource(properties, beans));
        SqlSessionFactory sessionFactory = factory.getObject();
        if (sessionFactory == null) {
            throw new IllegalStateException("创建总线 SqlSessionFactory 失败");
        }
        for (Class<?> mapper : MapperXmlRegistrar.BUILTIN_MAPPERS) {
            if (!sessionFactory.getConfiguration().hasMapper(mapper)) {
                sessionFactory.getConfiguration().addMapper(mapper);
            }
        }
        return sessionFactory;
    }

    @Bean
    @Conditional(BoundDataSourceCondition.class)
    public SqlSessionTemplate busSqlSessionTemplate(
            @Qualifier("busSqlSessionFactory") SqlSessionFactory sqlSessionFactory) {
        return new SqlSessionTemplate(sqlSessionFactory);
    }

    @Bean
    @Conditional(BoundDataSourceCondition.class)
    public OutboxMapper busOutboxMapper(@Qualifier("busSqlSessionTemplate") SqlSessionTemplate template) {
        return template.getMapper(OutboxMapper.class);
    }

    @Bean
    @Conditional(BoundDataSourceCondition.class)
    public AggregateVersionMapper busAggregateVersionMapper(
            @Qualifier("busSqlSessionTemplate") SqlSessionTemplate template) {
        return template.getMapper(AggregateVersionMapper.class);
    }

    @Bean
    @Conditional(BoundDataSourceCondition.class)
    public DeadLetterMapper busDeadLetterMapper(@Qualifier("busSqlSessionTemplate") SqlSessionTemplate template) {
        return template.getMapper(DeadLetterMapper.class);
    }

    @Bean
    @Conditional(BoundDataSourceCondition.class)
    public RepublishMapper busRepublishMapper(@Qualifier("busSqlSessionTemplate") SqlSessionTemplate template) {
        return template.getMapper(RepublishMapper.class);
    }

    /** 绑定模式下的事务模板只用于 relay/回填；业务事务相同 DataSource 时仍可加入。 */
    @Bean(name = "busTransactionTemplate")
    @Conditional(BoundDataSourceCondition.class)
    public TransactionTemplate busBoundTransactionTemplate(SyncProperties properties, BeanFactory beans) {
        return new TransactionTemplate(new DataSourceTransactionManager(boundDataSource(properties, beans)));
    }

    @Bean
    public DomainGuard domainGuard(SyncProperties properties) {
        return DomainGuard.check(properties);
    }

    @Bean
    public RealtimeOverrideTracker realtimeOverrideTracker() {
        return new RealtimeOverrideTracker();
    }

    @Bean
    public OutboxWriter outboxWriter(SnowflakeIdGenerator ids, AggregateVersionMapper versionMapper,
                                     OutboxStore outboxStore, ObjectProvider<RealtimeOverrideTracker> overrides,
                                     SyncProperties properties, Environment environment) {
        String producer = StringUtils.hasText(properties.getProducer())
                ? properties.getProducer() : environment.getProperty("spring.application.name", "unknown");
        return new OutboxWriter(ids, versionMapper, outboxStore, overrides, producer,
                properties.getPublisher().getShardCount(), properties);
    }

    /**
     * 开启 relay 且接入方未提供 {@link RedissonClient} 时，按 {@code spring.data.redis} 创建。
     * 已有 Bean 则复用，便于覆盖集群、密码与编解码。
     */
    @Bean(destroyMethod = "shutdown")
    @ConditionalOnMissingBean(RedissonClient.class)
    @ConditionalOnProperty(prefix = "bus", name = "enabled", havingValue = "true")
    public RedissonClient busRedissonClient(Environment environment) {
        return BusRedissonClients.create(environment);
    }

    @Bean
    public DomainComponentsFactory domainComponentsFactory(SyncProperties properties,
                                                           ObjectProvider<RedissonClient> redisson,
                                                           SnowflakeIdGenerator ids, OutboxStore outboxStore,
                                                           DeadLetterMapper deadLetterMapper,
                                                           RepublishMapper republishMapper,
                                                           RealtimeOverrideTracker overrides, OutboxWriter outboxWriter,
                                                           ObjectProvider<MeterRegistry> meters,
                                                           ObjectProvider<DataDomain<?>> domains,
                                                           ObjectProvider<Producer<String, String>> producers,
                                                             Environment environment,
                                                             @Qualifier("busTransactionTemplate") TransactionTemplate tx) {
        return new DomainComponentsFactory(properties, redisson, ids, outboxStore, deadLetterMapper,
                republishMapper, overrides, outboxWriter, meters, domains, producers, environment, tx);
    }

    @Bean
    public DomainRegistry domainRegistry(SyncProperties properties, DomainComponentsFactory factory,
                                         ObjectProvider<RedissonClient> redisson,
                                         ObjectProvider<DataSource> dataSource, BeanFactory beans) {
        properties.configuredDomains().forEach(properties::payloadMode);
        properties.validateLimits();
        if (properties.getRelayDomains() != null && !properties.getRelayDomains().isEmpty()
                && !properties.isEnabled()) {
            throw new IllegalStateException("配置 bus.relay-domains 时必须设置 bus.enabled=true");
        }
        if (properties.getRelayDomains() != null) {
            List<String> unknown = properties.getRelayDomains().stream()
                    .filter(domain -> !properties.configuredDomains().contains(domain)).toList();
            if (!unknown.isEmpty()) {
                throw new IllegalStateException("bus.relay-domains 包含未配置的域：" + unknown);
            }
        }
        if (properties.isEnabled() && redisson.getIfAvailable() == null) {
            throw new IllegalStateException("开启 relay 必须提供 RedissonClient，或配置 spring.data.redis 以便自动创建");
        }
        if (properties.isSchemaUpdate()) {
            DataSource source = StringUtils.hasText(properties.getDatasourceBean())
                    ? boundDataSource(properties, beans) : dataSource.getIfAvailable();
            if (source == null) {
                throw new IllegalStateException("bus.schema-update=true 需要 DataSource");
            }
            ProducerSchemaInitializer.update(new JdbcTemplate(source));
        }
        Map<String, DomainComponents> components = new LinkedHashMap<>();
        for (String domain : properties.configuredDomains()) {
            components.put(domain, factory.build(domain, !properties.shouldRelay(domain)));
        }
        return new DomainRegistry(properties.defaultDomain(), components);
    }

    /** 业务服务按域注入；默认域的写入器由注册表查找。 */
    @Bean
    public ChangeRecorder changeRecorder(DomainRegistry registry) {
        return registry.recorder(registry.defaultDomain());
    }

    @Bean
    public ChangePublisher changePublisher(DomainRegistry registry) {
        return new ChangePublisher(registry);
    }

    @Bean
    public BusinessEventPublisher businessEventPublisher(OutboxWriter outboxWriter, SyncProperties properties) {
        return new BusinessEventPublisher(outboxWriter, properties);
    }

    private static DataSource boundDataSource(SyncProperties properties, BeanFactory beans) {
        String name = properties.getDatasourceBean().trim();
        try {
            DataSource source = beans.getBean(name, DataSource.class);
            if (source == null) {
                throw new IllegalStateException("bus.datasource-bean 指向的 DataSource 为空：" + name);
            }
            return source;
        } catch (BeansException e) {
            throw new IllegalStateException("bus.datasource-bean 指定的 DataSource 不存在或类型不符：" + name, e);
        }
    }

    /** 显式绑定数据源时停用全局 Mapper 扫描，避免总线 Mapper 同时落到只读主库。 */
    public static final class BoundDataSourceCondition extends SpringBootCondition {
        @Override
        public ConditionOutcome getMatchOutcome(ConditionContext context, AnnotatedTypeMetadata metadata) {
            boolean bound = StringUtils.hasText(context.getEnvironment().getProperty("bus.datasource-bean"));
            return new ConditionOutcome(bound, bound ? "已配置 bus.datasource-bean" : "未配置 bus.datasource-bean");
        }
    }

    public static final class DefaultDataSourceCondition extends SpringBootCondition {
        @Override
        public ConditionOutcome getMatchOutcome(ConditionContext context, AnnotatedTypeMetadata metadata) {
            boolean fallback = !StringUtils.hasText(context.getEnvironment().getProperty("bus.datasource-bean"));
            return new ConditionOutcome(fallback, fallback ? "使用现有数据源装配" : "已显式绑定 bus.datasource-bean");
        }
    }
}
