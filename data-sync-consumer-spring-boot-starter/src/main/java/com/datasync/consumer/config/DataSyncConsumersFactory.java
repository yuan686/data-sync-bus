package com.datasync.consumer.config;

import com.datasync.common.DomainKey;
import com.datasync.common.EnvelopeCodec;
import com.datasync.common.MessageEnvelope;
import com.datasync.common.PayloadMode;
import com.datasync.consumer.Change;
import com.datasync.consumer.ChangeHandler;
import com.datasync.consumer.ConsumeLogCallback;
import com.datasync.consumer.DataSyncConsumers;
import com.datasync.consumer.DataSyncConsumers.SyncConsumer;
import com.datasync.consumer.DefaultConsumeLogCallback;
import com.datasync.consumer.MirrorDefinition;
import com.datasync.consumer.SnapshotLoader;
import com.datasync.consumer.SyncStatus;
import com.datasync.consumer.internal.AggregateSyncStatus;
import com.datasync.consumer.internal.ChangeWriter;
import com.datasync.consumer.internal.ConsumerFactory;
import com.datasync.consumer.internal.ConsumerProperties;
import com.datasync.consumer.internal.ConsumerWorker;
import com.datasync.consumer.internal.JdbcChangeWriter;
import com.datasync.consumer.internal.SnapshotFiller;
import com.datasync.consumer.internal.SyncMeters;
import com.datasync.consumer.internal.SyncMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.springframework.beans.factory.BeanFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.StringUtils;

import javax.sql.DataSource;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * 按配置与域定义创建消费者。配置有误时启动失败，不留到消费时才暴露。
 *
 * <p>包内实现，不是公开扩展点。默认 PAYLOAD 路径不要求 {@code SnapshotLoader}。
 * 仅当某域 {@code payload-mode=ID} 时才要求该 Bean，并且只接受 {@code schemaVersion=3} 的消息。</p>
 *
 * @author yuan686
 */
class DataSyncConsumersFactory {

    private static final String WRITER_JDBC = "jdbc";
    private static final String WRITER_CUSTOM = "custom";

    private final DataSyncConsumerProperties properties;
    private final String applicationName;
    private final BeanFactory beans;
    private final Function<ConsumerProperties, Supplier<Consumer<String, String>>> kafka;

    DataSyncConsumersFactory(DataSyncConsumerProperties properties, String applicationName, BeanFactory beans,
                             Function<ConsumerProperties, Supplier<Consumer<String, String>>> kafka) {
        this.properties = properties;
        this.applicationName = applicationName;
        this.beans = beans;
        this.kafka = kafka;
    }

    DataSyncConsumers create(List<MirrorDefinition<?>> definitions) {
        Map<String, MirrorDefinition<?>> mirrors = index(definitions, MirrorDefinition::domain);
        Map<String, SnapshotLoader<?>> loaders = snapshotLoaders();
        Map<String, ChangeHandler<?>> handlers = changeHandlers();
        Map<String, SyncConsumer> consumers = new LinkedHashMap<>();
        if (properties.getBatchSize() < 1 || properties.getBatchSize() > 1000) {
            throw new IllegalStateException("data-sync.consumer.batch-size 必须在 1 到 1000 之间");
        }
        properties.getDomains().forEach((name, config) -> {
            if (!config.isEnabled()) {
                return;
            }
            ConsumerProperties resolved = properties.resolve(name, applicationName);
            ConsumerFactory.validate(resolved, DataSyncConsumerProperties.PREFIX);
            SnapshotLoader<?> loader = loaders.get(name);
            if (resolved.getPayloadMode().idMode() && loader == null) {
                throw new IllegalStateException("数据域 " + name + " 为 ID 模式，必须提供 SnapshotLoader");
            }
            String writer = writerMode(name, config);
            ChangeHandler<?> handler = handlers.get(name);
            if (customMode(writer, handler, mirrors.containsKey(name))) {
                if (handler == null) {
                    throw new IllegalStateException("数据域 " + name + " 配置了 writer=custom，必须注册 ChangeHandler");
                }
                consumers.put(name, custom(handler, mirrors.get(name), resolved, loader));
                return;
            }
            if (!mirrors.containsKey(name)) {
                throw new IllegalStateException("数据域 " + name + " 已开启消费，但没有对应的 MirrorDefinition");
            }
            consumers.put(name, mirror(mirrors.get(name), config, resolved, loader, handler));
        });
        return new DataSyncConsumers(consumers);
    }

    private static String writerMode(String name, DataSyncConsumerProperties.Domain config) {
        String writer = config.getWriter();
        if (!StringUtils.hasText(writer) || WRITER_JDBC.equalsIgnoreCase(writer)) {
            return WRITER_JDBC;
        }
        if (WRITER_CUSTOM.equalsIgnoreCase(writer)) {
            return WRITER_CUSTOM;
        }
        throw new IllegalStateException("数据域 " + name + " 的 writer 只能是 jdbc 或 custom，当前=" + writer);
    }

    /** 显式 custom，或未声明镜像表但注册了处理器时，走自定义处理、不写镜像表。 */
    private static boolean customMode(String writer, ChangeHandler<?> handler, boolean hasMirror) {
        if (WRITER_CUSTOM.equals(writer)) {
            return true;
        }
        return handler != null && !hasMirror;
    }

    private static <T> Map<String, T> index(List<T> items, Function<T, DomainKey<?>> domainOf) {
        Map<String, T> indexed = new LinkedHashMap<>();
        for (T item : items) {
            if (indexed.putIfAbsent(domainOf.apply(item).name(), item) != null) {
                throw new IllegalStateException("数据域 " + domainOf.apply(item).name() + " 重复注册");
            }
        }
        return indexed;
    }

    @SuppressWarnings("unchecked")
    private Map<String, SnapshotLoader<?>> snapshotLoaders() {
        Map<String, SnapshotLoader<?>> indexed = new LinkedHashMap<>();
        beans.getBeanProvider(SnapshotLoader.class).orderedStream().forEach(loader -> {
            String name = loader.domain().name();
            if (indexed.putIfAbsent(name, loader) != null) {
                throw new IllegalStateException("数据域 " + name + " 重复注册 SnapshotLoader");
            }
        });
        return indexed;
    }

    @SuppressWarnings("unchecked")
    private Map<String, ChangeHandler<?>> changeHandlers() {
        Map<String, ChangeHandler<?>> indexed = new LinkedHashMap<>();
        beans.getBeanProvider(ChangeHandler.class).orderedStream().forEach(handler -> {
            String name = handler.domain().name();
            if (indexed.putIfAbsent(name, handler) != null) {
                throw new IllegalStateException("数据域 " + name + " 重复注册 ChangeHandler");
            }
        });
        return indexed;
    }

    @SuppressWarnings("unchecked")
    private <P> SyncConsumer mirror(MirrorDefinition<P> definition, DataSyncConsumerProperties.Domain config,
                                    ConsumerProperties resolved, SnapshotLoader<?> loader, ChangeHandler<?> handler) {
        JdbcTemplate jdbc = jdbcTemplate(config);
        if (jdbc == null) {
            throw new IllegalStateException("数据域 " + resolved.getDomain() + " 写镜像表需要 DataSource");
        }
        String table = StringUtils.hasText(config.getTable()) ? config.getTable() : definition.table();
        if (config.isSchemaUpdate()) {
            if (definition.ddl() == null) {
                throw new IllegalStateException("数据域 " + resolved.getDomain() + " 开启了 schema-update，但定义里没有 ddl");
            }
            MirrorSchemaInitializer.update(jdbc, table, definition.table(), definition.ddl());
        }
        ChangeWriter<Change<P>> writer = new JdbcChangeWriter<>(jdbc, table, definition.keyColumn(),
                definition.columns(), new TransactionTemplate(transactionManager(jdbc.getDataSource())));
        ChangeHandler<P> typed = typedHandler(definition.domain(), handler);
        if (typed != null) {
            ChangeWriter<Change<P>> jdbcWriter = writer;
            writer = changes -> {
                jdbcWriter.upsertBatch(changes);
                typed.handle(changes);
            };
        }
        return consumer(definition.domain(), definition.deletedFlag(), writer, resolved, (SnapshotLoader<P>) loader);
    }

    @SuppressWarnings("unchecked")
    private <P> SyncConsumer custom(ChangeHandler<?> handler, MirrorDefinition<?> definition,
                                    ConsumerProperties resolved, SnapshotLoader<?> loader) {
        DomainKey<P> domain;
        Function<P, Integer> deletedFlag;
        ChangeHandler<P> typed = (ChangeHandler<P>) handler;
        if (definition != null) {
            if (!definition.domain().payloadType().equals(handler.domain().payloadType())) {
                throw new IllegalStateException("数据域 " + resolved.getDomain()
                        + " 的 MirrorDefinition 与 ChangeHandler 快照类型不一致");
            }
            domain = (DomainKey<P>) definition.domain();
            deletedFlag = ((MirrorDefinition<P>) definition).deletedFlag();
        } else {
            domain = (DomainKey<P>) handler.domain();
            deletedFlag = typed::deleted;
        }
        ChangeWriter<Change<P>> writer = typed::handle;
        return consumer(domain, deletedFlag, writer, resolved, (SnapshotLoader<P>) loader);
    }

    @SuppressWarnings("unchecked")
    private static <P> ChangeHandler<P> typedHandler(DomainKey<P> domain, ChangeHandler<?> handler) {
        if (handler == null) {
            return null;
        }
        if (!domain.payloadType().equals(handler.domain().payloadType())) {
            throw new IllegalStateException("数据域 " + domain.name()
                    + " 的 MirrorDefinition 与 ChangeHandler 快照类型不一致");
        }
        return (ChangeHandler<P>) handler;
    }

    private <P> SyncConsumer consumer(DomainKey<P> domain, Function<P, Integer> deletedFlag,
                                      ChangeWriter<Change<P>> writer, ConsumerProperties resolved,
                                      SnapshotLoader<P> loader) {
        Class<P> type = domain.payloadType();
        PayloadMode mode = resolved.getPayloadMode();
        Function<String, Change<P>> parser = json -> {
            MessageEnvelope<P> envelope = EnvelopeCodec.read(json, type);
            rejectModeMismatch(mode, envelope.getSchemaVersion());
            if (!resolved.getDomain().equals(envelope.getDomain())) {
                throw new IllegalArgumentException("消息数据域与订阅域不一致，期望="
                        + resolved.getDomain() + "，实际=" + envelope.getDomain()
                        + "，请确认生产者与消费者配置的域和主题一致");
            }
            return Change.of(envelope, () -> EnvelopeCodec.readPayload("{}", type), deletedFlag);
        };
        SnapshotFiller<P> filler = new SnapshotFiller<>(mode, loader, deletedFlag);
        ChangeWriter<Change<P>> filling = changes -> writer.upsertBatch(filler.fill(changes));
        ConsumeLogCallback logCallback = beans.getBeanProvider(ConsumeLogCallback.class)
                .getIfAvailable(DefaultConsumeLogCallback::new);
        int concurrency = resolved.getConcurrency();
        List<SyncStatus> parts = new ArrayList<>(concurrency);
        for (int i = 0; i < concurrency; i++) {
            parts.add(new SyncStatus());
        }
        AggregateSyncStatus status = new AggregateSyncStatus(parts);
        SyncMetrics metrics = metrics(resolved, status);
        List<ConsumerWorker> workers = new ArrayList<>(concurrency);
        for (int i = 0; i < concurrency; i++) {
            String name = concurrency == 1 ? "数据同步 " + domain.name()
                    : "数据同步 " + domain.name() + "[" + (i + 1) + "/" + concurrency + "]";
            workers.add(new ConsumerWorker(resolved, name, kafka.apply(resolved), parser::apply, filling,
                    parts.get(i), metrics, logCallback));
        }
        return new SyncConsumer(workers, status);
    }

    private static void rejectModeMismatch(PayloadMode mode, Integer schemaVersion) {
        if (mode.idMode()) {
            if (!Integer.valueOf(MessageEnvelope.SCHEMA_VERSION_ID).equals(schemaVersion)) {
                throw new IllegalArgumentException("ID 模式只接受 schemaVersion=3，实际=" + schemaVersion);
            }
            return;
        }
        if (schemaVersion != null && schemaVersion >= MessageEnvelope.SCHEMA_VERSION_ID) {
            throw new IllegalArgumentException("PAYLOAD 模式拒绝 schemaVersion=" + schemaVersion);
        }
    }

    private JdbcTemplate jdbcTemplate(DataSyncConsumerProperties.Domain config) {
        DataSource dataSource = StringUtils.hasText(config.getDataSource())
                ? beans.getBean(config.getDataSource(), DataSource.class)
                : beans.getBeanProvider(DataSource.class).getIfAvailable();
        return dataSource == null ? null : new JdbcTemplate(dataSource);
    }

    /**
     * 始终按 jdbcTemplate 使用的数据源建事务管理器，避免容器内唯一事务管理器绑定其它数据源时
     * 镜像写入不在预期事务内。
     */
    private DataSourceTransactionManager transactionManager(DataSource dataSource) {
        return new DataSourceTransactionManager(dataSource);
    }

    private SyncMetrics metrics(ConsumerProperties resolved, SyncStatus status) {
        MeterRegistry registry = beans.getBeanProvider(MeterRegistry.class).getIfAvailable();
        return registry == null ? SyncMetrics.NOOP
                : SyncMeters.register(registry, DataSyncConsumerProperties.PREFIX + "." + resolved.getDomain(), status);
    }
}
