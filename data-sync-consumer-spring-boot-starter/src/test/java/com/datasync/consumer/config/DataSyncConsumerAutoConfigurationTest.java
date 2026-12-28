package com.datasync.consumer.config;

import com.datasync.common.domain.DomainKey;
import com.datasync.consumer.change.ChangeHandler;
import com.datasync.consumer.change.ConsumeLogCallback;
import com.datasync.consumer.change.DefaultConsumeLogCallback;
import com.datasync.consumer.mirror.MirrorDefinition;
import com.datasync.consumer.runtime.ConsumerProperties;
import com.datasync.consumer.runtime.DataSyncConsumers;

import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.CompositeHealthContributor;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.context.annotation.ImportCandidates;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * 验证 DataSyncConsumerAutoConfiguration 的行为。
 * @author yuan686
 */
class DataSyncConsumerAutoConfigurationTest {

    private final ApplicationContextRunner runner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(DataSyncConsumerAutoConfiguration.class))
            .withPropertyValues("spring.application.name=demo");

    @Test
    void isRegisteredForAutoConfiguration() {
        assertThat(ImportCandidates.load(AutoConfiguration.class, getClass().getClassLoader()))
                .contains(DataSyncConsumerAutoConfiguration.class.getName());
    }

    @Test
    void injectableAndIdleWhenNoDomainIsEnabled() {
        runner.withPropertyValues("data-sync.consumer.health-enabled=true").run(context -> {
            assertThat(context).hasNotFailed().hasSingleBean(CompositeHealthContributor.class);
            DataSyncConsumers consumers = context.getBean(DataSyncConsumers.class);
            assertThat(consumers.statuses()).isEmpty();
            assertThat(consumers.status(DomainKey.of("asset-category", Map.class)).isCaughtUp()).isFalse();
        });
    }

    @Test
    void registersDefaultLogCallbackAndAllowsCustomReplacement() {
        runner.run(context -> assertThat(context).hasSingleBean(ConsumeLogCallback.class)
                .getBean(ConsumeLogCallback.class).isInstanceOf(DefaultConsumeLogCallback.class));
        ConsumeLogCallback custom = message -> { };
        runner.withBean(ConsumeLogCallback.class, () -> custom).run(context -> {
            assertThat(context).hasSingleBean(ConsumeLogCallback.class);
            assertThat(context.getBean(ConsumeLogCallback.class)).isSameAs(custom);
        });
    }

    @Test
    void failsStartupWhenEnabledDomainHasNoDefinition() {
        runner.withPropertyValues("data-sync.consumer.bootstrap-servers=localhost:9092",
                        "data-sync.consumer.domains.asset-category.enabled=true")
                .run(context -> assertThat(context).hasFailed().getFailure()
                        .rootCause().hasMessageContaining("asset-category"));
    }

    @Test
    void failsStartupWhenCustomWriterHasNoHandler() {
        runner.withPropertyValues("data-sync.consumer.bootstrap-servers=localhost:9092",
                        "data-sync.consumer.domains.asset-category.enabled=true",
                        "data-sync.consumer.domains.asset-category.writer=custom")
                .run(context -> assertThat(context).hasFailed().getFailure()
                        .rootCause().hasMessageContaining("ChangeHandler"));
    }

    @Test
    void derivesTopicAndGroupAndAllowsOverride() {
        runner.withPropertyValues("data-sync.consumer.bootstrap-servers=localhost:9092",
                        "data-sync.consumer.batch-size=50",
                        "data-sync.consumer.domains.asset-category.enabled=false",
                        "data-sync.consumer.domains.asset-name.group-id=custom",
                        "data-sync.consumer.domains.asset-name.topic=t1")
                .run(context -> {
                    DataSyncConsumerProperties properties = context.getBean(DataSyncConsumerProperties.class);
                    ConsumerProperties category = properties.resolve("asset-category", "demo");
                    assertThat(properties.getDomains().get("asset-category").isSchemaUpdate()).isTrue();
                    assertThat(properties.getDomains().get("asset-category").getWriter()).isEqualTo("jdbc");
                    assertThat(category.getTopic()).isEqualTo("bus.v1.asset-category");
                    assertThat(category.getGroupId()).isEqualTo("demo.asset-category");
                    assertThat(category.getBatchSize()).isEqualTo(50);
                    ConsumerProperties name = properties.resolve("asset-name", "demo");
                    assertThat(name.getTopic()).isEqualTo("t1");
                    assertThat(name.getGroupId()).isEqualTo("custom");
                });
    }

    @Test
    void definitionRejectsMistakesThatWouldOtherwiseBeSilent() {
        DomainKey<Map> key = DomainKey.of("asset-category", Map.class);
        assertThatThrownBy(() -> MirrorDefinition.of(key).table("t").key("id").column("name", p -> p.get("name")).build())
                .hasMessageContaining("deleted");
        assertThatThrownBy(() -> MirrorDefinition.of(key).column("is_deleted", p -> 0))
                .hasMessageContaining("is_deleted");
        assertThatThrownBy(() -> MirrorDefinition.of(key).table("t").key("id").deleted(p -> 0)
                .column("id", p -> p.get("id")).build()).hasMessageContaining("主键列");
    }
}
