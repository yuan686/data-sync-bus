package com.datasync.notification.config;

import com.datasync.common.domain.DomainKey;
import com.datasync.consumer.config.DataSyncConsumerAutoConfiguration;
import com.datasync.notification.NotificationTestDatabase;
import com.datasync.notification.handler.NotificationHandler;
import com.datasync.notification.handler.NotificationSubscription;
import com.datasync.notification.runtime.NotificationRuntime;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * 验证只有处理器时只建收件箱，不因加入依赖强制创建通知意图表。
 */
@SuppressWarnings({"rawtypes", "unchecked"})
class DataSyncNotificationAutoConfigurationTest {

    private static final DomainKey<Map> DOMAIN = DomainKey.of("order-paid", Map.class);
    private final DataSource dataSource = NotificationTestDatabase.open();
    private final JdbcTemplate jdbc = new JdbcTemplate(dataSource);

    @BeforeEach
    void reset() {
        jdbc.execute("DROP TABLE IF EXISTS bus_notification_intent, bus_notification_inbox");
    }

    @Test
    void localOnlyNotificationCreatesInboxButNoIntentTable() {
        NotificationHandler<Map> handler = NotificationHandler.of(NotificationSubscription.of("local-notice", DOMAIN),
                (event, actions) -> { });
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DataSyncConsumerAutoConfiguration.class,
                        DataSyncNotificationAutoConfiguration.class))
                .withBean(DataSource.class, () -> dataSource)
                .withBean("localNotice", NotificationHandler.class, () -> handler)
                .withPropertyValues("data-sync.consumer.bootstrap-servers=unused:9092",
                        "data-sync.notification.schema-update=true", "spring.application.name=demo")
                .run(context -> {
                    assertThat(context).hasNotFailed();
                    assertThat(context).hasSingleBean(NotificationRuntime.class);
                    NotificationRuntime runtime = context.getBean(NotificationRuntime.class);
                    assertThat(runtime.consumerStatuses()).containsKey("local-notice");
                    assertThat(runtime.resumeConsumer("local-notice")).isFalse();
                    assertThat(jdbc.queryForObject("""
                            SELECT COUNT(*) FROM information_schema.tables
                            WHERE table_schema = DATABASE() AND table_name = 'bus_notification_inbox'
                            """, Integer.class)).isEqualTo(1);
                    assertThat(jdbc.queryForObject("""
                            SELECT COUNT(*) FROM information_schema.tables
                            WHERE table_schema = DATABASE() AND table_name = 'bus_notification_intent'
                            """, Integer.class)).isZero();
                });
    }
}
