package com.datasync.starter.domain;

import com.datasync.starter.cleanup.OutboxCleaner;
import com.datasync.starter.config.DomainComponents;
import com.datasync.starter.delivery.RelayWorker;
import com.datasync.starter.monitoring.DeliveryMonitor;
import com.datasync.starter.outbox.ChangeRecorder;
import com.datasync.starter.republish.BackfillExecutor;
import com.datasync.starter.republish.RepublishService;
import com.datasync.starter.support.BusinessException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.util.StringUtils;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 一个进程里各数据域的运行时索引；单域/多域共用查找入口。 */
@Slf4j
public class DomainRegistry {

    private final String defaultDomain;
    private final Map<String, DomainComponents> components;

    public DomainRegistry(String defaultDomain, Map<String, DomainComponents> components) {
        this.defaultDomain = defaultDomain;
        this.components = new LinkedHashMap<>(components);
    }

    public String defaultDomain() {
        return defaultDomain;
    }

    /** 该域未配置时返回不记录的实现；总线已开启时告警，避免域名写错后变更无声丢失。 */
    public ChangeRecorder recorder(String domain) {
        DomainComponents host = components.get(domain);
        if (host != null) {
            return host.recorder();
        }
        if (!components.isEmpty()) {
            log.warn("总线告警 域 {} 未配置，变更不会记录，已配置的域 {}", domain, components.keySet());
        }
        return ChangeRecorder.disabled();
    }

    /** 按主键发布时读快照用；只写 outbox 模式启动时不强制提供，用到时才报错。 */
    public DataDomain<?> dataDomain(String domain) {
        DomainComponents host = components.get(domain);
        if (host == null || host.dataDomain() == null) {
            throw new IllegalStateException("数据域 " + domain + " 没有对应的 DataDomain，不能按主键发布");
        }
        return host.dataDomain();
    }

    /** 不传用默认域，传入未配置的域直接拒绝。 */
    public RepublishService republishService(String requested) {
        String name = StringUtils.hasText(requested) ? requested.trim() : defaultDomain;
        DomainComponents host = components.get(name);
        if (host == null || host.republish() == null) {
            throw new BusinessException("数据域未配置：" + name + "，请检查 bus.domain 或 bus.domains");
        }
        return host.republish();
    }

    /**
     * 启动已配置域的通知与 relay。未配置返回 false。
     *
     * @return 本次启动成功或已经在运行
     */
    public boolean startDomain(String domain) {
        DomainComponents host = components.get(domain);
        if (host == null) {
            return false;
        }
        host.start();
        return true;
    }

    /**
     * 停止该域 relay 与通知；已装配的 ChangeRecorder 仍可写 outbox。未配置返回 false。
     */
    public boolean stopDomain(String domain) {
        DomainComponents host = components.get(domain);
        if (host == null) {
            return false;
        }
        host.stop();
        return true;
    }

    public boolean isDomainRunning(String domain) {
        DomainComponents host = components.get(domain);
        return host != null && host.running();
    }

    public List<RelayWorker> workers() {
        return components.values().stream().flatMap(c -> c.workers().stream()).toList();
    }

    public List<DeliveryMonitor> monitors() {
        return components.values().stream().flatMap(c -> c.monitors().stream()).toList();
    }

    public List<BackfillExecutor> executors() {
        return components.values().stream().flatMap(c -> c.executors().stream()).toList();
    }

    public List<OutboxCleaner> cleaners() {
        return components.values().stream().flatMap(c -> c.cleaners().stream()).toList();
    }

    public List<DomainComponents> all() {
        return List.copyOf(components.values());
    }
}
