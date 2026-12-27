package com.datasync.consumer.internal;

import com.datasync.consumer.SyncStatus;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * @author yuan686
 */
class AggregateSyncStatusTest {

    @Test
    void aggregatesCaughtUpLagAndTheActiveFailureReason() {
        SyncStatus recovered = new SyncStatus();
        recovered.markCaughtUp();
        recovered.setLag(0);
        recovered.onFailure("旧错误");
        recovered.onSuccess();

        SyncStatus paused = new SyncStatus();
        paused.onFailure("当前错误");
        paused.markSuspended("当前错误");
        paused.setLag(7);

        AggregateSyncStatus aggregate = new AggregateSyncStatus(List.of(recovered, paused));

        assertFalse(aggregate.isCaughtUp());
        assertTrue(aggregate.isSuspended());
        assertEquals(7, aggregate.getLag());
        assertEquals(1, aggregate.getConsecutiveFailures());
        assertEquals("当前错误", aggregate.getLastError(), "应归因于当前暂停的消费者，而不是首个旧错误");
    }

    @Test
    void unknownLagFromAnyConsumerPropagatesAsUnknown() {
        SyncStatus known = new SyncStatus();
        known.setLag(3);
        SyncStatus initializing = new SyncStatus();

        AggregateSyncStatus aggregate = new AggregateSyncStatus(List.of(known, initializing));

        assertEquals(-1, aggregate.getLag());
        assertFalse(aggregate.isCaughtUp());
    }
}
