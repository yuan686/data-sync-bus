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
 * 按主键发布变更的主 API：在当前业务事务内登记变更，提交前锁版本并写 outbox。
 *
 * <p>PAYLOAD 模式再读最终快照；ID 模式只登记主键，提交后由 relay 回调本域
 * {@code DataDomain.loadSnapshot} 再投递完整消息。总线关闭或该域未配置时不记录、不抛错。</p>
 *
 * <p>调用约定：</p>
 * <ul>
 *   <li>必须先写业务表，再发布，且处于真实 Spring 事务内；只读事务或事务外调用会抛
 *       {@link IllegalStateException}。</li>
 *   <li>发布的主键应是本事务改过或锁住的行。</li>
 *   <li>{@code publish} 只接受 {@link Operation#CREATE} 或 {@link Operation#UPDATE}；
 *       删除使用 {@link #delete}。</li>
 *   <li>空主键集合直接忽略。主键会去重并按升序分批（每批 500）。</li>
 * </ul>
 *
 * @author yuan686
 */
public class ChangePublisher {

    /** 每批最多处理 500 个主键，限制单次查询和写入的数据量。 */
    private static final int CHUNK = 500;

    private final DomainRegistry registry;

    /**
     * @param registry 按域查找写入器与 {@code DataDomain}
     */
    public ChangePublisher(DomainRegistry registry) {
        this.registry = registry;
    }

    /**
     * 发布新增或修改。
     *
     * @param key      数据域
     * @param tenantId 租户 ID，同一事务内同一聚合必须一致
     * @param ids      本事务改过或锁住的聚合主键
     * @param op       {@link Operation#CREATE} 或 {@link Operation#UPDATE}；删除用 {@link #delete}
     * @param <P>      快照类型
     * @throws BusinessException        操作类型非法、主键为空，或 PAYLOAD 模式下有主键查不到快照
     * @throws IllegalStateException    当前线程没有真实事务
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

    /**
     * 发布删除。只传主键，消息内容为空对象，不要求业务行仍存在。
     *
     * @param key      数据域
     * @param tenantId 租户 ID
     * @param ids      被删除的聚合主键
     * @throws BusinessException     主键为空
     * @throws IllegalStateException 当前线程没有真实事务
     */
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
