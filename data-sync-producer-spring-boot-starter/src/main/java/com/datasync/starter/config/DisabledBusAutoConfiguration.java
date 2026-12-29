package com.datasync.starter.config;

import com.datasync.starter.domain.DomainRegistry;
import com.datasync.starter.outbox.BusinessEventPublisher;
import com.datasync.starter.outbox.ChangePublisher;
import com.datasync.starter.outbox.ChangeRecorder;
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

    /**
     * 总线关闭时提供空数据域注册表占位 Bean
     */
    @Bean
    @ConditionalOnMissingBean
    public DomainRegistry domainRegistry() {
        return new DomainRegistry(null, Map.of());
    }

    /**
     * 总线关闭时提供不记录变更的记录器
     * @return 不记录任何变更的记录器
     */
    @Bean
    @ConditionalOnMissingBean
    public ChangeRecorder changeRecorder() {
        return ChangeRecorder.disabled();
    }

    /**
     * 总线关闭时提供不写 outbox 的变更发布器
     * @param registry 注册表或指标注册表
     */
    @Bean
    @ConditionalOnMissingBean
    public ChangePublisher changePublisher(DomainRegistry registry) {
        return new ChangePublisher(registry);
    }

    /**
     * 总线关闭时提供不写 outbox 的业务事件发布器
     * @return 事务内业务事件发布器
     */
    @Bean
    @ConditionalOnMissingBean
    public BusinessEventPublisher businessEventPublisher() {
        return BusinessEventPublisher.disabled();
    }
}
