package com.datasync.common.support;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证批量分批与去重排序。
 */
class BatchesTest {

    @Test
    void forEachChunkSplitsRemainderAndSkipsEmpty() {
        List<List<Integer>> chunks = new ArrayList<>();
        Batches.forEachChunk(List.<Integer>of(), BusConstants.CHUNK_SIZE, chunks::add);
        assertTrue(chunks.isEmpty());

        List<Integer> items = new ArrayList<>();
        for (int i = 1; i <= BusConstants.CHUNK_SIZE + 1; i++) {
            items.add(i);
        }
        Batches.forEachChunk(items, BusConstants.CHUNK_SIZE, chunk -> chunks.add(List.copyOf(chunk)));
        assertEquals(2, chunks.size());
        assertEquals(BusConstants.CHUNK_SIZE, chunks.get(0).size());
        assertEquals(1, chunks.get(1).size());
        assertEquals(BusConstants.CHUNK_SIZE + 1, chunks.get(1).get(0));
    }

    @Test
    void forEachChunkRejectsNonPositiveSize() {
        assertThrows(IllegalArgumentException.class,
                () -> Batches.forEachChunk(List.of(1), 0, chunk -> {
                }));
    }

    @Test
    void sortedDistinctRemovesDuplicatesAndOrders() {
        assertEquals(List.of(1L, 2L, 3L), Batches.sortedDistinct(List.of(3L, 1L, 2L, 1L)));
        assertEquals(List.of(1L, 2L), Batches.sortedDistinct(Set.of(2L, 1L)));
    }
}
