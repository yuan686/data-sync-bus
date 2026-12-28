package com.datasync.starter.config;

import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.domain.DomainGuard;
import com.datasync.starter.domain.DomainRegistry;
import com.datasync.starter.mapper.AggregateVersionMapper;
import com.datasync.starter.mapper.DeadLetterMapper;
import com.datasync.starter.mapper.OutboxMapper;
import com.datasync.starter.republish.RepublishMapper;
import com.datasync.starter.outbox.AggregateVersionLocker;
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

    private static final String MAPPER_BASE_PACKAGES = "com.datasync.starter.mapper,com.datasync.starter.republish";
    private static final String DATASOURCE_BEAN_PROPERTY = "bus.datasource-bean";
    private static final String SQL_SESSION_FACTORY_BEAN = "busSqlSessionFactory";
    private static final String SQL_SESSION_TEMPLATE_BEAN = "busSqlSessionTemplate";
    private static final String TRANSACTION_TEMPLATE_BEAN = "busTransactionTemplate";

    /**
     * 创建按 worker-id 配置的雪花 ID 生成器
     * @param properties 配置属性
     */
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
        scanner.setBasePackage(MAPPER_BASE_PACKAGES);
        return scanner;
    }

    /**
     * 创建总线 Mapper XML 注册器以绑定独立 SqlSessionFactory
     * @param beans Spring BeanFactory
     * @param properties 配置属性
     */
    @Bean
    public MapperXmlRegistrar mapperXmlRegistrar(BeanFactory beans, SyncProperties properties) {
        SqlSessionFactory factory = StringUtils.hasText(properties.getDatasourceBean())
                ? beans.getBean(SQL_SESSION_FACTORY_BEAN, SqlSessionFactory.class)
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

    /**
     * 创建总线专用的 SqlSessionTemplate
     */
    @Bean
    @Conditional(BoundDataSourceCondition.class)
    public SqlSessionTemplate busSqlSessionTemplate(
            @Qualifier(SQL_SESSION_FACTORY_BEAN) SqlSessionFactory sqlSessionFactory) {
        return new SqlSessionTemplate(sqlSessionFactory);
    }

    /**
     * 创建总线 outbox Mapper
     * @return 总线 outbox Mapper
     */
    @Bean
    @Conditional(BoundDataSourceCondition.class)
    public OutboxMapper busOutboxMapper(@Qualifier(SQL_SESSION_TEMPLATE_BEAN) SqlSessionTemplate template) {
        return template.getMapper(OutboxMapper.class);
    }

    /**
     * 创建总线聚合版本 Mapper
     * @return 总线聚合版本 Mapper
     */
    @Bean
    @Conditional(BoundDataSourceCondition.class)
    public AggregateVersionMapper busAggregateVersionMapper(
            @Qualifier(SQL_SESSION_TEMPLATE_BEAN) SqlSessionTemplate template) {
        return template.getMapper(AggregateVersionMapper.class);
    }

    /**
     * 创建总线死信 Mapper
     * @return 总线死信 Mapper
     */
    @Bean
    @Conditional(BoundDataSourceCondition.class)
    public DeadLetterMapper busDeadLetterMapper(@Qualifier(SQL_SESSION_TEMPLATE_BEAN) SqlSessionTemplate template) {
        return template.getMapper(DeadLetterMapper.class);
    }

    /**
     * 创建总线重发批次 Mapper
     * @return 总线重发批次 Mapper
     */
    @Bean
    @Conditional(BoundDataSourceCondition.class)
    public RepublishMapper busRepublishMapper(@Qualifier(SQL_SESSION_TEMPLATE_BEAN) SqlSessionTemplate template) {
        return template.getMapper(RepublishMapper.class);
    }

    /** 绑定模式下的事务模板只用于 relay/回填；业务事务相同 DataSource 时仍可加入。 */
    @Bean(name = TRANSACTION_TEMPLATE_BEAN)
    @Conditional(BoundDataSourceCondition.class)
    public TransactionTemplate busBoundTransactionTemplate(SyncProperties properties, BeanFactory beans) {
        return new TransactionTemplate(new DataSourceTransactionManager(boundDataSource(properties, beans)));
    }

    /**
     * 创建数据域一致性校验器
     * @param properties 配置属性
     */
    @Bean
    public DomainGuard domainGuard(SyncProperties properties) {
        return DomainGuard.check(properties);
    }

    /**
     * 创建实时变更覆盖跟踪器，用于回填时跳过已实时投递的聚合
     * @return 实时变更覆盖跟踪器
     */
    @Bean
    public RealtimeOverrideTracker realtimeOverrideTracker() {
        return new RealtimeOverrideTracker();
    }

    /**
     * 同聚合版本加锁与递增。
     *
     * @param versionMapper 版本表 Mapper
     * @return 事务内版本锁入口
     */
    @Bean
    @ConditionalOnMissingBean(AggregateVersionLocker.class)
    public AggregateVersionLocker aggregateVersionLocker(AggregateVersionMapper versionMapper) {
        return new AggregateVersionLocker(versionMapper);
    }

    /**
     * 事务内写 outbox 的唯一入口。
     *
     * @param ids 发号器
     * @param versionLocker 版本锁入口
     * @param outboxStore outbox 写入口
     * @param overrides 实时覆盖跟踪器
     * @param properties 总线配置
     * @param environment Spring 环境
     * @return outbox 写入器
     */
    @Bean
    public OutboxWriter outboxWriter(SnowflakeIdGenerator ids, AggregateVersionLocker versionLocker,
                                     OutboxStore outboxStore, ObjectProvider<RealtimeOverrideTracker> overrides,
                                     SyncProperties properties, Environment environment) {
        return new OutboxWriter(ids, versionLocker, outboxStore, overrides,
                properties.producerName(environment),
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

    /**
     * 创建数据域组件工厂
     * @param properties 配置属性
     * @param ids 主键集合
     * @param outboxStore outbox 状态存储
     * @param outboxWriter outbox 写入器
     * @param environment Spring 环境
     */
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
                                                           @Qualifier(TRANSACTION_TEMPLATE_BEAN) TransactionTemplate tx) {
        return new DomainComponentsFactory(properties, redisson, ids, outboxStore, deadLetterMapper,
                republishMapper, overrides, outboxWriter, meters, domains, producers, environment, tx);
    }

    /**
     * 创建并注册全部已配置数据域的组件注册表
     * @param properties 配置属性
     * @param factory 数据域组件工厂
     * @param dataSource 业务数据源
     * @param beans Spring BeanFactory
     * @return 数据域组件注册表
     */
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

    /**
     * 创建事务内 outbox 变更发布器
     * @param registry 注册表或指标注册表
     */
    @Bean
    public ChangePublisher changePublisher(DomainRegistry registry) {
        return new ChangePublisher(registry);
    }

    /**
     * 创建事务内业务事件发布器
     * @param outboxWriter outbox 写入器
     * @param properties 配置属性
     * @return 事务内业务事件发布器
     */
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
            boolean bound = StringUtils.hasText(context.getEnvironment().getProperty(DATASOURCE_BEAN_PROPERTY));
            return new ConditionOutcome(bound, bound ? "已配置 bus.datasource-bean" : "未配置 bus.datasource-bean");
        }
    }

    public static final class DefaultDataSourceCondition extends SpringBootCondition {
        @Override
        public ConditionOutcome getMatchOutcome(ConditionContext context, AnnotatedTypeMetadata metadata) {
            boolean fallback = !StringUtils.hasText(context.getEnvironment().getProperty(DATASOURCE_BEAN_PROPERTY));
            return new ConditionOutcome(fallback, fallback ? "使用现有数据源装配" : "已显式绑定 bus.datasource-bean");
        }
    }
}
