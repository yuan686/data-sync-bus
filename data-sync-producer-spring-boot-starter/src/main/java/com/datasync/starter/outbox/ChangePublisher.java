package com.datasync.starter.outbox;

import com.datasync.common.DomainKey;
import com.datasync.common.Operation;
import com.datasync.starter.domain.DataDomain;
import com.datasync.starter.domain.DomainRegistry;
import com.datasync.starter.support.BusinessException;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

/**
 * 按主键发布变更（主 API）：在当前业务事务内登记变更，提交前锁版本并写 outbox。
 * PAYLOAD 再读最终快照；ID 只登记主键，提交后由 relay 回调本域 {@code loadSnapshot} 再投递完整消息。
 * 总线关闭或该域未配置时不记录。
 *
 * <p>必须先写业务表再发布，且发布的主键应是本事务改过或锁住的行。</p>
 */
public class ChangePublisher {

    /** 单次查询与写入的主键上限（PERF-005/006）。 */
    private static final int CHUNK = 500;

    private final DomainRegistry registry;

    public ChangePublisher(DomainRegistry registry) {
        this.registry = registry;
    }

    /**
     * 发布新增或修改。
     *
     * @param op CREATE 或 UPDATE；删除用 {@link #delete}
     * @throws BusinessException PAYLOAD 模式下有主键查不到快照，业务事务随之回滚
     */
    public <P> void publish(DomainKey<P> key, Long tenantId, Collection<Long> ids, Operation op) {
        if (op != Operation.CREATE && op != Operation.UPDATE) {
            throw new BusinessException("publish 只支持 CREATE 和 UPDATE，删除请调用 delete：" + op);
        }
        ChangeRecorder recorder = registry.recorder(key.name());
        if (!recorder.isEnabled() || ids == null || ids.isEmpty()) {
            return;
        }
        ChangeRecorder.requireTransaction();
        List<List<Long>> batches = chunks(ids);
        if (recorder.idMode()) {
            batches.forEach(chunk -> recorder.recordReload(tenantId, chunk, op));
            return;
        }
        DataDomain<?> dataDomain = registry.dataDomain(key.name());
        for (List<Long> chunk : batches) {
            java.util.Map<Long, ?> loaded = dataDomain.loadSnapshot(chunk);
            List<Long> missing = chunk.stream().filter(id -> loaded.get(id) == null).toList();
            if (!missing.isEmpty()) {
                throw new BusinessException("数据域 " + key.name() + " 未查到主键 " + missing + " 的快照，"
                        + "请确认业务数据已写入且快照查询能读到这些记录");
            }
            recorder.recordReload(tenantId, chunk, op);
        }
    }

    /** 发布删除：只传主键，消息内容为空对象，不要求业务行仍存在。 */
    public void delete(DomainKey<?> key, Long tenantId, Collection<Long> ids) {
        ChangeRecorder recorder = registry.recorder(key.name());
        if (!recorder.isEnabled() || ids == null || ids.isEmpty()) {
            return;
        }
        ChangeRecorder.requireTransaction();
        for (List<Long> chunk : chunks(ids)) {
            recorder.recordReload(tenantId, chunk, Operation.DELETE);
        }
    }

    /** 去重并按主键升序分批，让并发事务以相同顺序锁版本行，减少死锁。 */
    private static List<List<Long>> chunks(Collection<Long> ids) {
        if (ids.stream().anyMatch(Objects::isNull)) {
            throw new BusinessException("聚合主键不能为空，请检查传入的主键列表");
        }
        List<Long> sorted = ids.stream().distinct().sorted().toList();
        List<List<Long>> chunks = new ArrayList<>();
        for (int from = 0; from < sorted.size(); from += CHUNK) {
            chunks.add(sorted.subList(from, Math.min(from + CHUNK, sorted.size())));
        }
        return chunks;
    }
}
