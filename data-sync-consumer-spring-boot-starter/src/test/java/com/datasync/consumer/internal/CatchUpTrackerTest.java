package com.datasync.consumer.internal;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CatchUpTrackerTest {

    private static final TopicPartition TP = new TopicPartition("bus.v1.property", 0);

    @Test
    void committedOffsetBeyondEndMeansTopicWasRecreated() {
        assertTrue(CatchUpTracker.aheadOfEnd(Set.of(TP),
                Map.of(TP, new OffsetAndMetadata(5)), Map.of(TP, 0L)));
        assertFalse(CatchUpTracker.aheadOfEnd(Set.of(TP),
                Map.of(TP, new OffsetAndMetadata(5)), Map.of(TP, 5L)));
        assertFalse(CatchUpTracker.aheadOfEnd(Set.of(TP), Map.of(), Map.of(TP, 0L)));
    }
}
