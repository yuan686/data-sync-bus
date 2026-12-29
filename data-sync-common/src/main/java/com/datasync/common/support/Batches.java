package com.datasync.common.support;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.function.Consumer;

/**
 * 批量处理共用入口：统一分批遍历与去重排序，避免各处手写 subList 循环。
 *
 * @author yuan686
 */
public final class Batches {

    private Batches() {
    }

    /**
     * 按固定大小分批遍历集合；空集合不回调。
     *
     * @param items     待遍历元素
     * @param chunkSize 每批大小，必须大于 0
     * @param action    每批处理逻辑
     * @param <T>       元素类型
     */
    public static <T> void forEachChunk(Collection<T> items, int chunkSize, Consumer<? super List<T>> action) {
        if (chunkSize <= 0) {
            throw new IllegalArgumentException("chunkSize 必须大于 0：" + chunkSize);
        }
        if (items == null || items.isEmpty()) {
            return;
        }
        List<T> list = items instanceof List<T> existing ? existing : new ArrayList<>(items);
        for (int from = 0; from < list.size(); from += chunkSize) {
            action.accept(list.subList(from, Math.min(from + chunkSize, list.size())));
        }
    }

    /**
     * 去重并按自然顺序升序排列。
     *
     * @param items 待处理元素，调用方保证元素非空
     * @param <T>   可比较元素类型
     * @return 去重升序列表
     */
    public static <T extends Comparable<T>> List<T> sortedDistinct(Collection<T> items) {
        return items.stream().distinct().sorted(Comparator.naturalOrder()).toList();
    }
}
