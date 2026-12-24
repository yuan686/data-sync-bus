package com.datasync.starter.config;

import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.domain.DomainGuard;
import com.datasync.starter.domain.DomainRegistry;
import com.datasync.starter.mapper.AggregateVersionMapper;
import com.datasync.starter.mapper.DeadLetterMapper;
import com.datasync.starter.republish.RepublishMapper;
import com.datasync.starter.outbox.ChangePublisher;
import com.datasync.starter.outbox.ChangeRecorder;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.outbox.OutboxWriter;
import com.datasync.starter.republish.RealtimeOverrideTracker;
import com.datasync.starter.support.SnowflakeIdGenerator;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.kafka.clients.producer.Producer;
import org.mybatis.spring.mapper.MapperScannerConfigurer;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.StringUtils;

import javax.sql.DataSource;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * outbox 写入与按域运行时装配。{@code bus.outbox.enabled=true} 或 {@code bus.enabled=true} 时生效。
 * 本配置不选主：relay 归属交给 Redisson 分片锁（PERF-102）。只写 outbox 时 Redisson 可选。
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

    /** starter 自带 Mapper 自动扫描，接入方无需额外 @MapperScan（S-5）。 */
    @Bean
    public MapperScannerConfigurer busMapperScannerConfigurer() {
        MapperScannerConfigurer scanner = new MapperScannerConfigurer();
        scanner.setBasePackage("com.datasync.starter.mapper,com.datasync.starter.republish");
        return scanner;
    }

    @Bean
    public MapperXmlRegistrar mapperXmlRegistrar(SqlSessionFactory sqlSessionFactory) {
        return new MapperXmlRegistrar(sqlSessionFactory);
    }

    /** 供域工厂创建的非 Bean 组件显式划定事务边界（S-1，TXN-002/003）。 */
    @Bean
    @ConditionalOnMissingBean(TransactionTemplate.class)
    public TransactionTemplate busTransactionTemplate(PlatformTransactionManager transactionManager) {
        return new TransactionTemplate(transactionManager);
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
                                                           Environment environment, TransactionTemplate tx) {
        return new DomainComponentsFactory(properties, redisson, ids, outboxStore, deadLetterMapper,
                republishMapper, overrides, outboxWriter, meters, domains, producers, environment, tx);
    }

    @Bean
    public DomainRegistry domainRegistry(SyncProperties properties, DomainComponentsFactory factory,
                                         ObjectProvider<RedissonClient> redisson,
                                         ObjectProvider<DataSource> dataSource) {
        properties.configuredDomains().forEach(properties::payloadMode);
        properties.validateLimits();
        if (properties.isEnabled() && redisson.getIfAvailable() == null) {
            throw new IllegalStateException("开启 relay 必须提供 RedissonClient，或配置 spring.data.redis 以便自动创建");
        }
        if (properties.isSchemaUpdate()) {
            DataSource source = dataSource.getIfAvailable();
            if (source == null) {
                throw new IllegalStateException("bus.schema-update=true 需要 DataSource");
            }
            ProducerSchemaInitializer.update(new JdbcTemplate(source));
        }
        boolean writeOnly = !properties.isEnabled();
        Map<String, DomainComponents> components = new LinkedHashMap<>();
        for (String domain : properties.configuredDomains()) {
            components.put(domain, factory.build(domain, writeOnly));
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
}
