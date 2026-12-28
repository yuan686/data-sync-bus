package com.datasync.starter.config;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.datasync.common.domain.DomainKey;
import com.datasync.common.envelope.Operation;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.domain.DomainRegistry;
import com.datasync.starter.outbox.ChangePublisher;
import com.datasync.starter.outbox.ChangeRecorder;
import org.apache.ibatis.mapping.Environment;
import org.apache.ibatis.session.SqlSessionFactory;
import org.apache.ibatis.session.defaults.DefaultSqlSessionFactory;
import org.apache.ibatis.transaction.jdbc.JdbcTransactionFactory;
import org.apache.kafka.clients.producer.Producer;
import org.junit.jupiter.api.Test;
import org.redisson.api.RedissonClient;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.context.annotation.ImportCandidates;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.util.List;
import java.util.Map;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * 按 AutoConfiguration.imports 实际登记的配置装配，验证接入方看到的启动结果。
 * @author yuan686
 */
class ProducerWiringTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(registeredAutoConfigurations()));

    @Test
    void startsEveryDomainWhenDomainsIsYamlList() {
        runner.withUserConfiguration(Infrastructure.class)
                .withPropertyValues("bus.enabled=true", "bus.kafka.bootstrap-servers=localhost:9092",
                        "bus.domains[0]=asset-name", "bus.domains[1]=asset-type")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(DomainRegistry.class).workers())
                            .hasSize(2).allMatch(worker -> worker.isRunning());
                });
    }

    @Test
    void startsSingleDomain() {
        runner.withUserConfiguration(Infrastructure.class)
                .withPropertyValues("bus.enabled=true", "bus.kafka.bootstrap-servers=localhost:9092",
                        "bus.domain=asset-name")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(DomainRegistry.class).workers())
                            .hasSize(1).allMatch(worker -> worker.isRunning());
                });
    }

    @Test
    void relayDomainSelectionKeepsWritingButOnlyStartsDeliveryForSelectedDomains() {
        runner.withUserConfiguration(Infrastructure.class)
                .withPropertyValues("bus.enabled=true", "bus.kafka.bootstrap-servers=localhost:9092",
                        "bus.domains[0]=asset-name", "bus.domains[1]=asset-type",
                        "bus.relay-domains[0]=asset-name")
                .run(context -> {
                    DomainRegistry registry = context.getBean(DomainRegistry.class);
                    assertThat(context).hasNotFailed();
                    assertThat(registry.workers()).hasSize(1);
                    assertThat(registry.workers().get(0).isRunning()).isTrue();
                    assertThat(registry.isDomainRunning("asset-name")).isTrue();
                    assertThat(registry.isDomainRunning("asset-type")).isFalse();
                    assertThat(registry.recorder("asset-type").isEnabled()).isTrue();
                    assertThat(registry.startDomain("asset-type")).isFalse();
                    assertThat(registry.startDomain("asset-name")).isTrue();
                });
    }

    @Test
    void recorderIsInjectableAndNoopWhenBusDisabled() {
        runner.run(context -> {
            assertThat(context).hasNotFailed().hasSingleBean(ChangeRecorder.class).hasSingleBean(DomainRegistry.class);
            ChangeRecorder recorder = context.getBean(DomainRegistry.class).recorder("asset-name");
            assertThat(recorder.isEnabled()).isFalse();
            recorder.record(1L, 10L, Operation.UPDATE, Map.of("id", 10));
            context.getBean(ChangeRecorder.class).record(1L, 10L, Operation.UPDATE, Map.of("id", 10));
            context.getBean(ChangePublisher.class).publish(DomainKey.of("asset-name", Map.class), 1L, List.of(10L),
                    Operation.UPDATE);
        });
    }

    @Test
    void publisherIsWiredInWriteOnlyMode() {
        runner.withUserConfiguration(Infrastructure.class)
                .withPropertyValues("bus.outbox.enabled=true", "bus.domain=asset-name")
                .run(context -> {
                    assertThat(context).hasNotFailed().hasSingleBean(ChangePublisher.class);
                    assertThat(context.getBean(DomainRegistry.class).dataDomain("asset-name").domain())
                            .isEqualTo("asset-name");
                });
    }

    @Test
    void writeOnlyWorksWithoutRedisson() {
        runner.withUserConfiguration(WriteOnlyInfrastructure.class)
                .withPropertyValues("bus.outbox.enabled=true", "bus.domain=asset-name")
                .run(context -> {
                    assertThat(context).hasNotFailed().hasSingleBean(ChangePublisher.class);
                    assertThat(context.getBean(DomainRegistry.class).workers()).isEmpty();
                });
    }

    @Test
    void schemaUpdateWithoutDataSourceFails() {
        runner.withUserConfiguration(WriteOnlyInfrastructure.class)
                .withPropertyValues("bus.outbox.enabled=true", "bus.domain=asset-name", "bus.schema-update=true")
                .run(context -> assertThat(context).hasFailed()
                        .getFailure().hasMessageContaining("bus.schema-update=true 需要 DataSource"));
    }

    @Test
    void invalidPayloadModeFailsStartup() {
        runner.withUserConfiguration(Infrastructure.class)
                .withPropertyValues("bus.enabled=true", "bus.kafka.bootstrap-servers=localhost:9092",
                        "bus.domain=asset-name", "bus.payload-mode=BOTH")
                .run(context -> assertThat(context).hasFailed()
                        .getFailure().hasMessageContaining("payload-mode"));
    }

    @Test
    void customProducerDoesNotRequireBootstrapServers() {
        runner.withUserConfiguration(Infrastructure.class, CustomProducer.class)
                .withPropertyValues("bus.enabled=true", "bus.domain=asset-name")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(Producer.class)).isSameAs(context.getBean(CustomProducer.class).producer);
                });
    }

    @Test
    void missingBootstrapFailsWhenUsingDefaultProducer() {
        runner.withUserConfiguration(Infrastructure.class)
                .withPropertyValues("bus.enabled=true", "bus.domain=asset-name")
                .run(context -> assertThat(context).hasFailed()
                        .getFailure().hasMessageContaining("bus.kafka.bootstrap-servers"));
    }

    @Test
    void invalidBatchSizeFailsStartup() {
        runner.withUserConfiguration(Infrastructure.class)
                .withPropertyValues("bus.enabled=true", "bus.kafka.bootstrap-servers=localhost:9092",
                        "bus.domain=asset-name", "bus.publisher.batch-size=1001")
                .run(context -> assertThat(context).hasFailed()
                        .getFailure().hasMessageContaining("batch-size"));
    }

    @Test
    void messageLimitMustLeaveHeadroomBelowKafkaProducerRequestLimit() {
        runner.withUserConfiguration(Infrastructure.class)
                .withPropertyValues("bus.enabled=true", "bus.kafka.bootstrap-servers=localhost:9092",
                        "bus.domain=asset-name", "bus.publisher.max-message-bytes=1048576")
                .run(context -> assertThat(context).hasFailed()
                        .getFailure().hasMessageContaining("max.request.size"));
    }

    @Test
    void schedulesJobsWithoutHostEnableScheduling() {
        runner.withUserConfiguration(Infrastructure.class)
                .withPropertyValues("bus.enabled=true", "bus.kafka.bootstrap-servers=localhost:9092",
                        "bus.domain=asset-name")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context.getBean(DomainScheduler.class)).isInstanceOfSatisfying(SmartLifecycle.class,
                            scheduler -> assertThat(scheduler.isRunning()).isTrue());
                });
    }

    private static Class<?>[] registeredAutoConfigurations() {
        ClassLoader loader = ProducerWiringTest.class.getClassLoader();
        return StreamSupport.stream(ImportCandidates.load(
                        org.springframework.boot.autoconfigure.AutoConfiguration.class, loader).spliterator(), false)
                .filter(name -> name.startsWith("com.datasync."))
                .map(name -> org.springframework.util.ClassUtils.resolveClassName(name, loader))
                .toArray(Class<?>[]::new);
    }

    @Configuration
    static class Infrastructure {

        @Bean
        SqlSessionFactory sqlSessionFactory() {
            return new DefaultSqlSessionFactory(new MybatisConfiguration(
                    new Environment("test", new JdbcTransactionFactory(), new CountZeroDataSource())));
        }

        @Bean
        PlatformTransactionManager transactionManager() {
            return mock(PlatformTransactionManager.class);
        }

        @Bean
        RedissonClient redissonClient() {
            return mock(RedissonClient.class, RETURNS_DEEP_STUBS);
        }

        @Bean
        DataDomain<?> assetNameDomain() {
            return domain("asset-name");
        }

        @Bean
        DataDomain<?> assetTypeDomain() {
            return domain("asset-type");
        }

        private static DataDomain<?> domain(String name) {
            DataDomain<?> domain = mock(DataDomain.class);
            when(domain.domain()).thenReturn(name);
            return domain;
        }
    }

    @Configuration
    static class WriteOnlyInfrastructure {

        @Bean
        SqlSessionFactory sqlSessionFactory() {
            return new DefaultSqlSessionFactory(new MybatisConfiguration(
                    new Environment("test", new JdbcTransactionFactory(), mock(DataSource.class))));
        }

        @Bean
        PlatformTransactionManager transactionManager() {
            return mock(PlatformTransactionManager.class);
        }

        @Bean
        DataDomain<?> assetNameDomain() {
            DataDomain<?> domain = mock(DataDomain.class);
            when(domain.domain()).thenReturn("asset-name");
            return domain;
        }
    }

    @Configuration
    static class CustomProducer {

        final Producer<String, String> producer = mock(Producer.class);

        @Bean
        Producer<String, String> kafkaProducer() {
            return producer;
        }
    }
}
