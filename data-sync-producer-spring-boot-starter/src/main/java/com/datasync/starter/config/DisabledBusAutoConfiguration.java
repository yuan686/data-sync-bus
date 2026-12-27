package com.datasync.starter.config;

import com.datasync.starter.domain.DomainRegistry;
import com.datasync.starter.outbox.ChangePublisher;
import com.datasync.starter.outbox.ChangeRecorder;
import com.datasync.starter.outbox.BusinessEventPublisher;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;

import java.util.Map;

/**
 * 总线与 outbox 都关闭时提供不记录的实现，业务代码可以直接注入，不必判空。
 *
 * @author yuan686
 */
@AutoConfiguration(after = OutboxAutoConfiguration.class)
public class DisabledBusAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public DomainRegistry domainRegistry() {
        return new DomainRegistry(null, Map.of());
    }

    @Bean
    @ConditionalOnMissingBean
    public ChangeRecorder changeRecorder() {
        return ChangeRecorder.disabled();
    }

    @Bean
    @ConditionalOnMissingBean
    public ChangePublisher changePublisher(DomainRegistry registry) {
        return new ChangePublisher(registry);
    }

    @Bean
    @ConditionalOnMissingBean
    public BusinessEventPublisher businessEventPublisher() {
        return BusinessEventPublisher.disabled();
    }
}
