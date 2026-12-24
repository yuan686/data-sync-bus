package com.datasync.consumer.internal;

import com.datasync.common.PayloadMode;
import com.datasync.consumer.Change;
import com.datasync.consumer.SnapshotLoader;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * 消费端 ID 模式写库前批量回查整行。DELETE 不 load。缺行或 loader 失败抛错，不得用空 payload 写库。
 *
 * <p>默认 PAYLOAD 路径只校验非 DELETE 消息必须带 payload，不调用 {@code SnapshotLoader}。
 * 当前生产端投递的是完整快照，正常接入走 PAYLOAD。</p>
 *
 * @author yuan686
 */
public final class SnapshotFiller<P> {

    private static final int CHUNK = 500;

    private final PayloadMode mode;
    private final SnapshotLoader<P> loader;
    private final Function<P, Integer> deletedFlag;

    public SnapshotFiller(PayloadMode mode, SnapshotLoader<P> loader, Function<P, Integer> deletedFlag) {
        this.mode = mode == null ? PayloadMode.PAYLOAD : mode;
        this.loader = loader;
        this.deletedFlag = deletedFlag;
    }

    public List<Change<P>> fill(List<Change<P>> changes) {
        if (!mode.idMode() || changes.isEmpty()) {
            for (Change<P> change : changes) {
                rejectUnsupported(change);
            }
            return changes;
        }
        List<Long> ids = changes.stream().filter(change -> !change.isRemoved()).map(Change::getId).distinct().toList();
        Map<Long, P> loaded = loadAll(ids);
        List<Change<P>> filled = new ArrayList<>(changes.size());
        for (Change<P> change : changes) {
            rejectUnsupported(change);
            if (change.isRemoved()) {
                filled.add(change);
                continue;
            }
            P payload = loaded.get(change.getId());
            if (payload == null) {
                throw new IllegalStateException("ID 模式回查缺行 aggregateId=" + change.getId());
            }
            filled.add(change.withPayload(payload, deletedFlag));
        }
        return filled;
    }

    private Map<Long, P> loadAll(List<Long> ids) {
        Map<Long, P> loaded = new LinkedHashMap<>();
        for (int from = 0; from < ids.size(); from += CHUNK) {
            Collection<Long> chunk = ids.subList(from, Math.min(from + CHUNK, ids.size()));
            Map<Long, P> part = loader.load(chunk);
            if (part == null) {
                throw new IllegalStateException("SnapshotLoader 返回 null");
            }
            loaded.putAll(part);
        }
        return loaded;
    }

    private void rejectUnsupported(Change<P> change) {
        if (mode.idMode()) {
            return;
        }
        if (change.getPayload() == null && !change.isRemoved()) {
            throw new IllegalStateException("PAYLOAD 模式不得按空 payload 写镜像 eventId=" + change.getEventId());
        }
    }
}
