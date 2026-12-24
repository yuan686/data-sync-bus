package com.datasync.starter.domain;

import com.datasync.starter.config.SyncProperties;

/**
 * 启动时检查域名配置。真正的检查在创建这个 Bean 时调用 {@link SyncProperties#configuredDomains}，
 * 让「域名缺失」「domain/domains 同时配置」等问题在启动阶段暴露，而不是运行到写入时才失败。
 *
 * @author yuan686
 */
public final class DomainGuard {

    private DomainGuard() {
    }

    /**
     * 触发配置校验并返回守护实例，供 Spring 作为 Bean 持有。
     *
     * @param properties 总线配置
     * @return 守护实例
     */
    public static DomainGuard check(SyncProperties properties) {
        properties.configuredDomains();
        properties.validateLimits();
        properties.validatePublisher(30000);
        return new DomainGuard();
    }
}
