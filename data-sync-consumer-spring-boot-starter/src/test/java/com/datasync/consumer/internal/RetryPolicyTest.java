package com.datasync.consumer.internal;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * @author yuan686
 */
class RetryPolicyTest {

    @Test
    void backoffCapOnlyCapsDelayAndNeverChangesAttemptBudget() {
        RetryPolicy shortWait = new RetryPolicy(5, Duration.ofMillis(800));
        RetryPolicy longWait = new RetryPolicy(5, Duration.ofSeconds(30));

        for (int attempt = 1; attempt < 5; attempt++) {
            assertTrue(shortWait.canRetry(attempt));
            assertTrue(longWait.canRetry(attempt));
        }
        assertFalse(shortWait.canRetry(5));
        assertFalse(longWait.canRetry(5));
        assertEquals(800, shortWait.backoffMs(4));
        assertEquals(8_000, longWait.backoffMs(4));
    }
}
