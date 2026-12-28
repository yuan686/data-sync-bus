package com.datasync.starter.config;

import com.datasync.common.domain.DomainKey;
import com.datasync.common.envelope.Operation;
import com.datasync.starter.domain.DomainRegistry;
import com.datasync.starter.outbox.BusinessEventPublisher;
import com.datasync.starter.support.BusinessException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.util.Map;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 专用可写池与主库并存时，只靠 bus.datasource-bean 完成建表并写入 outbox，不要求全局 MyBatis 组件。
 *
 * @author yuan686
 */
class BoundDataSourceWiringMysqlTest {

    private final JdbcTemplate jdbc = new JdbcTemplate(LocalMysql.openProducer());
    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(OutboxAutoConfiguration.class));

    @BeforeEach
    @AfterEach
    void dropBusTables() {
        jdbc.execute("DROP TABLE IF EXISTS bus_outbox, bus_aggregate_version, bus_dead_letter, bus_republish_batch");
    }

    @Test
    void createsSchemaAndWritesOutboxThroughBoundDataSourceWithoutGlobalMybatis() {
        runner.withUserConfiguration(DataSources.class)
                .withPropertyValues("bus.outbox.enabled=true", "bus.domain=asset-name",
                        "bus.datasource-bean=writableDataSource", "bus.schema-update=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(jdbc.queryForList("SELECT table_name FROM information_schema.tables "
                            + "WHERE table_schema = DATABASE()", String.class))
                            .contains("bus_outbox", "bus_aggregate_version", "bus_dead_letter", "bus_republish_batch");

                    TransactionTemplate tx = context.getBean("busTransactionTemplate", TransactionTemplate.class);
                    DomainRegistry registry = context.getBean(DomainRegistry.class);
                    tx.executeWithoutResult(status -> registry.recorder("asset-name")
                            .record(1L, 10L, Operation.CREATE, Map.of("id", 10, "name", "绑定数据源")));

                    assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM bus_outbox WHERE domain = 'asset-name'",
                            Integer.class)).isEqualTo(1);
                    assertThat(jdbc.queryForObject("SELECT aggregate_id FROM bus_outbox WHERE domain = 'asset-name'",
                            Long.class)).isEqualTo(10L);
                });
    }

    @Test
    void unknownBoundDataSourceFailsWithTheConfiguredBeanName() {
        runner.withUserConfiguration(DataSources.class)
                .withPropertyValues("bus.outbox.enabled=true", "bus.domain=asset-name",
                        "bus.datasource-bean=missingDataSource")
                .run(context -> assertThat(context).hasFailed()
                        .getFailure().hasMessageContaining("missingDataSource"));
    }

    @Test
    void businessEventsStayIndependentAndKeepOrderingVersionPerEventKey() {
        runner.withUserConfiguration(DataSources.class)
                .withPropertyValues("bus.outbox.enabled=true", "bus.domain=order-events",
                        "bus.datasource-bean=writableDataSource", "bus.schema-update=true")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    BusinessEventPublisher publisher = context.getBean(BusinessEventPublisher.class);
                    TransactionTemplate tx = context.getBean("busTransactionTemplate", TransactionTemplate.class);
                    DomainKey<Object> domain = DomainKey.of("order-events", Object.class);

                    List<String> ids = tx.execute(status -> List.of(
                            publisher.publish(domain, 1L, 100L, Map.of("type", "OrderCreated", "orderId", 100)),
                            publisher.publish(domain, 1L, 100L, Map.of("type", "OrderPaid", "orderId", 100))));

                    assertThat(ids).hasSize(2).doesNotHaveDuplicates();
                    assertThat(jdbc.queryForList("SELECT aggregate_version FROM bus_outbox WHERE domain = 'order-events' "
                            + "ORDER BY aggregate_version", Long.class)).containsExactly(1L, 2L);
                    assertThat(jdbc.queryForList("SELECT op FROM bus_outbox WHERE domain = 'order-events'", String.class))
                            .containsOnly("UPDATE");
                    assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM bus_outbox WHERE domain = 'order-events' "
                            + "AND JSON_UNQUOTE(JSON_EXTRACT(payload_json, '$.type')) = 'OrderCreated'", Integer.class))
                            .isEqualTo(1);

                    tx.executeWithoutResult(status -> assertThatThrownBy(() -> publisher.publish(
                            domain, 1L, 101L, List.of("not", "an", "object")))
                            .isInstanceOf(BusinessException.class).hasMessageContaining("JSON 对象"));
                    assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM bus_outbox WHERE aggregate_id = 101",
                            Integer.class)).isZero();
                });
    }

    @Configuration(proxyBeanMethods = false)
    static class DataSources {

        @Bean
        DataSource readDataSource() {
            return mock(DataSource.class);
        }

        @Bean
        DataSource writableDataSource() {
            return LocalMysql.openProducer();
        }
    }
}
