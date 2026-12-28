package com.datasync.starter.config;

import com.datasync.starter.domain.DomainRegistry;
import org.springframework.context.SmartLifecycle;

import java.util.List;

/**
 * 统一生命周期：调度器就绪后再按域订阅唤醒、启动 relay；停止时相反。
 * phase 大于调度器，保证启动晚于调度器、停止早于调度器。
 *
 * @author yuan686
 */
public class ProducerLifecycle implements SmartLifecycle {

    private final DomainRegistry registry;
    private volatile boolean running;

    public ProducerLifecycle(DomainRegistry registry) {
        this.registry = registry;
    }

    /**
     * 返回生产端数据域注册表
     */
    public DomainRegistry registry() {
        return registry;
    }

    @Override
    public void start() {
        registry.all().forEach(DomainComponents::start);
        running = true;
    }

    @Override
    public void stop() {
        List<DomainComponents> all = registry.all();
        for (int i = all.size() - 1; i >= 0; i--) {
            all.get(i).stop();
        }
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return 100;
    }
}
