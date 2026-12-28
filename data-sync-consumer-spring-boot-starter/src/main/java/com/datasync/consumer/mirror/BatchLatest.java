package com.datasync.consumer.mirror;

import com.datasync.consumer.change.Change;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 同批按主键收拢：最大版本，以及该主键最后一条非删除快照。
 * DELETE 本身不带业务列，镜像写入靠这条快照落下删除前的行内容。
 *
 * @author yuan686
 */
final class BatchLatest {

    private BatchLatest() {
    }

    static <C extends Change<?>> List<Kept<C>> collapse(List<C> changes) {
        Map<Long, C> latest = new LinkedHashMap<>();
        Map<Long, C> latestSnapshot = new LinkedHashMap<>();
        for (C change : changes) {
            latest.merge(change.getId(), change,
                    (a, b) -> b.getAggregateVersion() >= a.getAggregateVersion() ? b : a);
            if (!change.isRemoved()) {
                latestSnapshot.merge(change.getId(), change,
                        (a, b) -> b.getAggregateVersion() >= a.getAggregateVersion() ? b : a);
            }
        }
        List<Kept<C>> kept = new ArrayList<>();
        for (C change : latest.values()) {
            C snapshot = change.isRemoved() ? latestSnapshot.get(change.getId()) : null;
            if (snapshot != null && snapshot.getAggregateVersion() >= change.getAggregateVersion()) {
                snapshot = null;
            }
            kept.add(new Kept<>(change, snapshot));
        }
        return kept;
    }

    record Kept<C extends Change<?>>(C latest, C snapshotBeforeDelete) {
    }
}
