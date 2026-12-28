package com.datasync.starter.republish;

import java.util.Collection;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * 回填快照窗口内的实时事件覆盖记录：同进程内 CHANGE 事件写入时登记聚合主键，
 * 回填写 SNAPSHOT 前查询并跳过这些主键，实现「实时流覆盖快照 READ」。
 *
 * <p>只保存有界的最近记录，用于本进程减载。跨实例正确性由版本行锁保证，不依赖本 Map。</p>
 *
 * @author yuan686
 */
public class RealtimeOverrideTracker {

    private static final int MAX_ENTRIES = 10000;

    private final Map<String, LinkedHashMap<Long, Long>> byDomain = new ConcurrentHashMap<>();

    /**
     * 标记已被实时变更覆盖的聚合主键
     * @param domain 数据域名称
     * @param aggregateIds 聚合主键集合
     */
    public void mark(String domain, Collection<Long> aggregateIds) {
        LinkedHashMap<Long, Long> marks = byDomain.computeIfAbsent(domain, k -> new LinkedHashMap<>());
        long now = System.currentTimeMillis();
        synchronized (marks) {
            for (Long id : aggregateIds) {
                marks.put(id, now);
            }
            trim(marks);
        }
    }

    /** @return 快照窗口开始后出现过实时事件的聚合主键 */
    public Set<Long> overridesSince(String domain, long sinceMs) {
        LinkedHashMap<Long, Long> marks = byDomain.get(domain);
        if (marks == null) {
            return Set.of();
        }
        synchronized (marks) {
            Set<Long> result = new HashSet<>();
            marks.forEach((id, time) -> {
                if (time >= sinceMs) {
                    result.add(id);
                }
            });
            return result;
        }
    }

    /**
     * 清理指定数据域的实时覆盖标记
     * @param domain 数据域名称
     */
    public void clear(String domain) {
        byDomain.remove(domain);
    }

    private static void trim(LinkedHashMap<Long, Long> marks) {
        Iterator<Map.Entry<Long, Long>> it = marks.entrySet().iterator();
        while (marks.size() > MAX_ENTRIES && it.hasNext()) {
            it.next();
            it.remove();
        }
    }
}
