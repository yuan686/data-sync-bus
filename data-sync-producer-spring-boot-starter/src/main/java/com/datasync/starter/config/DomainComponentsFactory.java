package com.datasync.starter.config;

import com.datasync.common.PayloadMode;
import com.datasync.starter.cleanup.OutboxCleaner;
import com.datasync.starter.delivery.BackoffPolicy;
import com.datasync.starter.delivery.DeliveryMetrics;
import com.datasync.starter.delivery.EnvelopeFactory;
import com.datasync.starter.delivery.IdSnapshotHydrator;
import com.datasync.starter.delivery.MessageDispatcher;
import com.datasync.starter.delivery.RelayStateService;
import com.datasync.starter.delivery.RelayWorker;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.mapper.DeadLetterMapper;
import com.datasync.starter.republish.RepublishMapper;
import com.datasync.starter.monitoring.DeliveryMonitor;
import com.datasync.starter.outbox.ChangeRecorder;
import com.datasync.starter.outbox.OutboxNotification;
import com.datasync.starter.outbox.OutboxStore;
import com.datasync.starter.outbox.OutboxWriter;
import com.datasync.starter.outbox.WakeupSignal;
import com.datasync.starter.republish.BackfillExecutor;
import com.datasync.starter.republish.BackfillPageWriter;
import com.datasync.starter.republish.RealtimeOverrideTracker;
import com.datasync.starter.republish.RepublishService;
import com.datasync.starter.support.SnowflakeIdGenerator;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.Producer;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.core.env.Environment;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.StringUtils;

import java.time.ZoneId;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * 按域创建全套运行时对象；单域/多域共用同一套构造逻辑，避免重复实现。
 *
 * @author yuan686
 */
public class DomainComponentsFactory {

    private final SyncProperties properties;
    private final ObjectProvider<RedissonClient> redisson;
    private final SnowflakeIdGenerator ids;
    private final OutboxStore outboxStore;
    private final DeadLetterMapper deadLetterMapper;
    private final RepublishMapper republishMapper;
    private final RealtimeOverrideTracker overrides;
    private final OutboxWriter outboxWriter;
    private final ObjectProvider<MeterRegistry> meters;
    private final ObjectProvider<DataDomain<?>> domains;
    private final ObjectProvider<Producer<String, String>> producers;
    private final Environment environment;
    private final TransactionTemplate tx;

    public DomainComponentsFactory(SyncProperties properties, ObjectProvider<RedissonClient> redisson, SnowflakeIdGenerator ids,
                                   OutboxStore outboxStore,
                                   DeadLetterMapper deadLetterMapper, RepublishMapper republishMapper,
                                   RealtimeOverrideTracker overrides, OutboxWriter outboxWriter,
                                   ObjectProvider<MeterRegistry> meters, ObjectProvider<DataDomain<?>> domains,
                                   ObjectProvider<Producer<String, String>> producers, Environment environment,
                                   @Qualifier("busTransactionTemplate") TransactionTemplate tx) {
        this.properties = properties;
        this.redisson = redisson;
        this.ids = ids;
        this.outboxStore = outboxStore;
        this.deadLetterMapper = deadLetterMapper;
        this.republishMapper = republishMapper;
        this.overrides = overrides;
        this.outboxWriter = outboxWriter;
        this.meters = meters;
        this.domains = domains;
        this.producers = producers;
        this.environment = environment;
        this.tx = tx;
    }

    /** writeOnly=true 时只装配写入与通知，不装配 relay/回填/监控。 */
    public DomainComponents build(String domain, boolean writeOnly) {
        SyncProperties view = properties.forDomain(domain);
        RedissonClient client = redisson.getIfAvailable();
        WakeupSignal wakeup = new WakeupSignal();
        OutboxNotification notification = new OutboxNotification(client, view.notifyChannel(domain), domain, wakeup);
        DataDomain<?> dataDomain = domains.orderedStream()
                .filter(candidate -> domain.equals(candidate.domain()))
                .findFirst().orElse(null);
        PayloadMode payloadMode = properties.payloadMode(domain);
        ChangeRecorder recorder = new ChangeRecorder(outboxWriter, notification, domain, domain,
                view.getPublisher().getMaxMessageBytes(), dataDomain, payloadMode);
        int shardCount = view.getPublisher().getShardCount();
        if (writeOnly) {
            return new DomainComponents(domain, dataDomain, notification, recorder, null, null, null, null, null,
                    outboxStore, shardCount);
        }
        if (client == null) {
            throw new IllegalStateException("开启 relay 必须提供 RedissonClient，或配置 spring.data.redis 以便自动创建");
        }
        if (dataDomain == null) {
            throw new IllegalStateException("bus.domains 包含 " + domain + "，但没有对应的 DataDomain");
        }
        String producerName = StringUtils.hasText(properties.getProducer())
                ? properties.getProducer() : environment.getProperty("spring.application.name", "unknown");

        SyncProperties.Publisher publisher = view.getPublisher();
        DeliveryMetrics metrics = new DeliveryMetrics(meters.getIfAvailable(), view.getMetricsPrefix(), domain);
        BackoffPolicy backoff = new BackoffPolicy(publisher.getBaseBackoffMs(), publisher.getMaxBackoffMs(),
                publisher.getJitterRatio());
        RelayStateService state = new RelayStateService(outboxStore, deadLetterMapper, ids, tx);
        EnvelopeFactory envelopeFactory = new EnvelopeFactory(domain, producerName,
                ZoneId.of(view.getRepublish().getZone()));
        MessageDispatcher dispatcher = new MessageDispatcher(producers::getIfAvailable, view.topic(domain),
                envelopeFactory, publisher.getMaxMessageBytes());
        IdSnapshotHydrator hydrator = new IdSnapshotHydrator(domain, payloadMode, dataDomain);
        Set<Integer> shards = new LinkedHashSet<>();
        for (int i = 0; i < publisher.getShardCount(); i++) {
            shards.add(i);
        }
        RelayWorker worker = new RelayWorker(domain, shards, publisher, client, state, dispatcher, hydrator, metrics,
                wakeup, backoff, shard -> properties.shardLock(domain, shard));
        DeliveryMonitor monitor = new DeliveryMonitor(outboxStore, metrics, view);
        BackfillPageWriter pageWriter = new BackfillPageWriter(outboxWriter, republishMapper, overrides, view, tx);
        BackfillExecutor executor = new BackfillExecutor(view, client, republishMapper, dataDomain, outboxStore,
                pageWriter, overrides, ids);
        RepublishService republish = new RepublishService(republishMapper, dataDomain, ids, domain,
                ZoneId.of(view.getRepublish().getZone()));
        OutboxCleaner cleaner = new OutboxCleaner(view, client, outboxStore, deadLetterMapper, republishMapper);
        return new DomainComponents(domain, dataDomain, notification, recorder, worker, monitor, executor, cleaner,
                republish, outboxStore, shardCount);
    }
}
