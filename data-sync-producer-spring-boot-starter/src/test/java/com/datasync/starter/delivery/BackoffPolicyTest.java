package com.datasync.starter.delivery;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 验证 BackoffPolicy 的行为。
 * @author yuan686
 */
class BackoffPolicyTest {

    @Test
    void capsExponentialDelayWithJitterDisabled() {
        BackoffPolicy policy = new BackoffPolicy(1000, 5000, 0, () -> 0);

        assertEquals(1000, policy.delayMs(1));
        assertEquals(2000, policy.delayMs(2));
        assertEquals(4000, policy.delayMs(3));
        assertEquals(5000, policy.delayMs(4));
        assertEquals(5000, policy.delayMs(5));
    }

    @Test
    void largeBaseDoesNotOverflow() {
        BackoffPolicy policy = new BackoffPolicy(Long.MAX_VALUE, Long.MAX_VALUE, 0, () -> 0);
        assertEquals(Long.MAX_VALUE, policy.delayMs(30));
    }

    @Test
    void appliesConfiguredJitter() {
        BackoffPolicy policy = new BackoffPolicy(1000, 30000, 0.2, () -> 1);
        assertEquals(1200, policy.delayMs(1));
    }
}
