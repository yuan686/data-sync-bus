package com.datasync.starter.outbox;

import com.datasync.common.ChangeSource;
import com.datasync.common.EnvelopeCodec;
import com.datasync.common.Operation;
import com.datasync.common.PayloadMode;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.support.BusinessException;
import org.slf4j.MDC;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * 事务内记录聚合变更。同一事务同一 {@code (domain, aggregate_id, source)} 在 {@code beforeCommit} 合并为一条 outbox。
 *
 * <p>业务优先用 {@link ChangePublisher}。已有现成快照、不想再查库时直接用本类。
 * PAYLOAD 的 loader 重载在锁版本之后调用；ID 模式 {@code beforeCommit} 不读快照，提交后由 relay 回查。
 * 总线关闭时写入器为空，{@code record} 直接返回。</p>
 *
 * <p>合并规则：同一事务同一聚合的多次登记合并操作类型。最后一次为 {@link Operation#DELETE} 则为删除，
 * 否则含 {@link Operation#CREATE} 为新增，其余为修改。同一事务同一聚合的 {@code tenantId} 必须一致。</p>
 *
 * <p>必须处于真实事务内。loader 必须只读、同数据源、无远程调用。
 * ID 模式下即使传入 snapshot，事务内也不会把它写入 outbox。</p>
 *
 * @author yuan686
 */
public class ChangeRecorder {

    private final OutboxWriter writer;
    private final OutboxNotification notification;
    private final String domain;
    private final String subject;
    private final int maxMessageBytes;
    private final DataDomain<?> dataDomain;
    private final PayloadMode payloadMode;
    private final Object txKey = new Object();

    /**
     * 默认 PAYLOAD 模式，按主键发布时不绑定 {@link DataDomain}。
     */
    public ChangeRecorder(OutboxWriter writer, OutboxNotification notification, String domain, String subject,
                          int maxMessageBytes) {
        this(writer, notification, domain, subject, maxMessageBytes, null, PayloadMode.PAYLOAD);
    }

    /**
     * @param writer           事务内写 outbox；为空时本实例不记录
     * @param notification     提交后唤醒 relay
     * @param domain           数据域
     * @param subject          告警与异常文案中的业务对象名
     * @param maxMessageBytes  快照字节上限
     * @param dataDomain       PAYLOAD 按主键发布时读取快照；ID 模式事务内不调用
     * @param payloadMode      该域投递模式；空视为 PAYLOAD
     */
    public ChangeRecorder(OutboxWriter writer, OutboxNotification notification, String domain, String subject,
                          int maxMessageBytes, DataDomain<?> dataDomain, PayloadMode payloadMode) {
        this.writer = writer;
        this.notification = notification;
        this.domain = domain;
        this.subject = subject;
        this.maxMessageBytes = maxMessageBytes;
        this.dataDomain = dataDomain;
        this.payloadMode = payloadMode == null ? PayloadMode.PAYLOAD : payloadMode;
    }

    /**
     * 总线关闭或域未配置时使用，{@code record} 直接返回。
     *
     * @return 不记录任何变更的实例
     */
    public static ChangeRecorder disabled() {
        return new ChangeRecorder(null, null, null, null, 0);
    }

    /**
     * @return 总线开启且该域已配置时为 {@code true}
     */
    public boolean isEnabled() {
        return writer != null;
    }

    /**
     * @return 该域为 ID 模式时为 {@code true}，事务内只登记主键
     */
    public boolean idMode() {
        return payloadMode.idMode();
    }

    /**
     * 显式传入快照。PAYLOAD 模式把该快照写入 outbox；ID 模式只保留主键，提交后由 relay 再读完整行。
     *
     * @param tenantId    租户 ID
     * @param aggregateId 聚合主键
     * @param op          操作类型
     * @param snapshot    当前整行快照，不能为空
     * @throws BusinessException     参数为空，或 PAYLOAD 快照超过 {@code bus.publisher.max-message-bytes}
     * @throws IllegalStateException 当前线程没有真实事务
     */
    public void record(Long tenantId, Long aggregateId, Operation op, Object snapshot) {
        if (writer == null) {
            return;
        }
        require(tenantId, "tenantId");
        require(aggregateId, "aggregateId");
        require(op, "op");
        require(snapshot, "snapshot");
        requireTransaction();
        encode(snapshot);
        enqueue(tenantId, aggregateId, op, snapshot, null, false);
    }

    /**
     * 事务内 loader 重载：锁版本后再调用 loader。loader 必须只读、同数据源、无远程调用。
     *
     * @param tenantId    租户 ID
     * @param aggregateId 聚合主键
     * @param op          操作类型
     * @param loader      按主键读取当前快照；返回空视为查不到
     * @param <P>         快照类型
     * @throws BusinessException     参数为空，或锁版本后 loader 未返回快照
     * @throws IllegalStateException 当前线程没有真实事务
     */
    public <P> void record(Long tenantId, Long aggregateId, Operation op, Function<Long, P> loader) {
        if (writer == null) {
            return;
        }
        require(loader, "loader");
        require(aggregateId, "aggregateId");
        require(tenantId, "tenantId");
        require(op, "op");
        requireTransaction();
        enqueue(tenantId, aggregateId, op, null, loader, false);
    }

    /**
     * 批量登记：同事务一次传入主键到快照的映射。空映射直接忽略。
     *
     * @param tenantId  租户 ID
     * @param snapshots 主键到当前整行快照；键和值都不能为空
     * @param op        操作类型
     * @param <P>       快照类型
     * @throws BusinessException     参数为空，或快照超过大小上限
     * @throws IllegalStateException 当前线程没有真实事务
     */
    public <P> void record(Long tenantId, Map<Long, P> snapshots, Operation op) {
        if (writer == null || snapshots == null || snapshots.isEmpty()) {
            return;
        }
        require(tenantId, "tenantId");
        require(op, "op");
        if (snapshots.keySet().stream().anyMatch(Objects::isNull)) {
            throw new BusinessException("聚合主键不能为空，请检查快照 Map 的键");
        }
        requireTransaction();
        snapshots.entrySet().stream().sorted(Map.Entry.comparingByKey()).forEach(entry -> {
            require(entry.getKey(), "aggregateId");
            require(entry.getValue(), "snapshot");
            encode(entry.getValue());
            enqueue(tenantId, entry.getKey(), op, entry.getValue(), null, false);
        });
    }

    /**
     * {@link ChangePublisher} 使用的按主键登记路径：提交前锁版本。
     * PAYLOAD 再读最终快照；ID 只写主键占位。业务代码通常不要直接调用。
     *
     * @param tenantId 租户 ID
     * @param ids      聚合主键
     * @param op       操作类型
     * @throws BusinessException     参数为空
     * @throws IllegalStateException 当前线程没有真实事务
     */
    public void recordReload(Long tenantId, Collection<Long> ids, Operation op) {
        if (writer == null || ids == null || ids.isEmpty()) {
            return;
        }
        require(tenantId, "tenantId");
        require(op, "op");
        if (ids.stream().anyMatch(Objects::isNull)) {
            throw new BusinessException("聚合主键不能为空，请检查传入的主键列表");
        }
        requireTransaction();
        ids.stream().distinct().sorted().forEach(id -> enqueue(tenantId, id, op, null, null, true));
    }

    static void requireTransaction() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()
                || !TransactionSynchronizationManager.isSynchronizationActive()) {
            throw new IllegalStateException("写 outbox 必须处于真实事务内，请确保业务行与 outbox 在同一事务中提交");
        }
    }

    private void enqueue(Long tenantId, Long aggregateId, Operation op, Object snapshot, Function<Long, ?> loader,
                         boolean reload) {
        Buffer buffer = buffer();
        Pending pending = buffer.pending.computeIfAbsent(aggregateId, id -> new Pending());
        if (pending.tenantId != null && !pending.tenantId.equals(tenantId)) {
            throw new BusinessException("同一事务内同一聚合的租户 ID 必须一致，请检查发布参数");
        }
        pending.tenantId = tenantId;
        pending.ops.add(op);
        pending.snapshot = snapshot;
        pending.loader = loader;
        pending.reload = pending.reload || reload;
        notification.afterCommit();
    }

    private Buffer buffer() {
        Buffer existing = (Buffer) TransactionSynchronizationManager.getResource(txKey);
        if (existing != null) {
            return existing;
        }
        Buffer created = new Buffer();
        TransactionSynchronizationManager.bindResource(txKey, created);
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override
            public void beforeCommit(boolean readOnly) {
                writeBuffered(created);
            }

            @Override
            public void afterCompletion(int status) {
                TransactionSynchronizationManager.unbindResourceIfPossible(txKey);
            }
        });
        return created;
    }

    private void writeBuffered(Buffer buffer) {
        if (buffer.pending.isEmpty()) {
            return;
        }
        List<Long> ids = buffer.pending.keySet().stream().sorted().toList();
        writer.lockVersions(domain, ids);
        Map<Long, ?> loaded = loadAfterLock(ids, buffer);
        Map<Long, Map<Long, OutboxWrite>> byTenant = new LinkedHashMap<>();
        for (Long id : ids) {
            Pending pending = buffer.pending.get(id);
            Operation op = mergeOp(pending.ops);
            byTenant.computeIfAbsent(pending.tenantId, tenant -> new LinkedHashMap<>())
                    .put(id, new OutboxWrite(op, payloadOf(id, op, pending, loaded)));
        }
        byTenant.forEach((tenantId, items) ->
                writer.write(domain, tenantId, items, ChangeSource.CHANGE, traceId()));
        buffer.pending.clear();
    }

    private Map<Long, ?> loadAfterLock(List<Long> ids, Buffer buffer) {
        if (payloadMode.idMode()) {
            return Map.of();
        }
        List<Long> reloadIds = new ArrayList<>();
        List<Long> loaderIds = new ArrayList<>();
        for (Long id : ids) {
            Pending pending = buffer.pending.get(id);
            if (mergeOp(pending.ops) == Operation.DELETE) {
                continue;
            }
            if (pending.reload) {
                reloadIds.add(id);
            } else if (pending.loader != null) {
                loaderIds.add(id);
            }
        }
        Map<Long, Object> loaded = new LinkedHashMap<>();
        for (Long id : loaderIds) {
            Object snapshot = buffer.pending.get(id).loader.apply(id);
            if (snapshot == null) {
                throw new BusinessException("数据域 " + domain + " 未查到主键 [" + id + "] 的快照，"
                        + "请确认业务数据已写入且快照查询能读到该记录");
            }
            loaded.put(id, snapshot);
        }
        if (reloadIds.isEmpty()) {
            return loaded;
        }
        if (dataDomain == null) {
            throw new IllegalStateException("数据域 " + domain + " 没有对应的 DataDomain，不能按主键发布");
        }
        for (int from = 0; from < reloadIds.size(); from += OutboxWriter.VERSION_CHUNK) {
            List<Long> chunk = reloadIds.subList(from, Math.min(from + OutboxWriter.VERSION_CHUNK, reloadIds.size()));
            loaded.putAll(dataDomain.loadSnapshot(chunk));
        }
        List<Long> missing = reloadIds.stream().filter(id -> loaded.get(id) == null).toList();
        if (!missing.isEmpty()) {
            throw new BusinessException("数据域 " + domain + " 未查到主键 " + missing + " 的快照，"
                    + "请确认业务数据已写入且快照查询能读到这些记录");
        }
        return loaded;
    }

    private String payloadOf(Long id, Operation op, Pending pending, Map<Long, ?> loaded) {
        if (op == Operation.DELETE) {
            return encode(Map.of());
        }
        if (payloadMode.idMode()) {
            return "{}";
        }
        Object snapshot = pending.reload || pending.loader != null ? loaded.get(id) : pending.snapshot;
        require(snapshot, "snapshot");
        return encode(snapshot);
    }

    static Operation mergeOp(List<Operation> ops) {
        if (ops.get(ops.size() - 1) == Operation.DELETE) {
            return Operation.DELETE;
        }
        return ops.contains(Operation.CREATE) ? Operation.CREATE : Operation.UPDATE;
    }

    private static void require(Object value, String field) {
        if (value == null) {
            throw new BusinessException(label(field) + " 不能为空");
        }
    }

    private static String label(String field) {
        return switch (field) {
            case "tenantId" -> "租户 ID";
            case "aggregateId" -> "聚合主键";
            case "op" -> "操作类型";
            case "snapshot" -> "数据快照";
            default -> field;
        };
    }

    private String encode(Object snapshot) {
        String json = EnvelopeCodec.writePayload(snapshot);
        int bytes = json.getBytes(StandardCharsets.UTF_8).length;
        if (bytes > maxMessageBytes) {
            throw new BusinessException("记录" + subject + "变更失败：快照 " + bytes
                    + " 字节，超过域上限 " + maxMessageBytes + " 字节");
        }
        return json;
    }

    private static String traceId() {
        String trace = MDC.get("traceId");
        return trace == null || trace.isBlank() ? null : trace;
    }

    private static final class Buffer {
        private final Map<Long, Pending> pending = new LinkedHashMap<>();
    }

    private static final class Pending {
        private Long tenantId;
        private final List<Operation> ops = new ArrayList<>();
        private Object snapshot;
        private Function<Long, ?> loader;
        private boolean reload;
    }
}
