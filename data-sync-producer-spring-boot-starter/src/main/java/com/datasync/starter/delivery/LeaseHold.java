package com.datasync.starter.delivery;

import lombok.extern.slf4j.Slf4j;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 本批领取后的行租约持有判定：按 token 续租，并用单调时钟判断 {@code renewStaleMs}。
 * 续租 0 行或超过 renewStaleMs 未续成功，本批不再持有。
 *
 * @author yuan686
 */
@Slf4j
final class LeaseHold {

    private static final long NANOS_PER_MILLI = 1_000_000L;

    private final RelayStateService state;
    private final List<Long> ids;
    private final String token;
    private final long leaseMs;
    private final long renewIntervalMs;
    private final long renewStaleMs;
    private final AtomicBoolean held = new AtomicBoolean(true);
    private final AtomicLong lastRenewNanos = new AtomicLong(System.nanoTime());
    private final AtomicLong lastAttemptNanos = new AtomicLong(0);

    LeaseHold(RelayStateService state, List<Long> ids, String token, long leaseMs, long renewIntervalMs,
              long renewStaleMs) {
        this.state = state;
        this.ids = ids;
        this.token = token;
        this.leaseMs = leaseMs;
        this.renewIntervalMs = renewIntervalMs;
        this.renewStaleMs = renewStaleMs;
    }

    void renewIfDue() {
        if (!held.get()) {
            return;
        }
        long now = System.nanoTime();
        if (now - lastRenewNanos.get() > renewStaleMs * NANOS_PER_MILLI) {
            lose("超过 renewStaleMs 未续租成功");
            return;
        }
        if (now - lastAttemptNanos.get() < renewIntervalMs * NANOS_PER_MILLI) {
            return;
        }
        lastAttemptNanos.set(now);
        int updated = state.renewLease(ids, token, leaseMs);
        if (updated == ids.size()) {
            lastRenewNanos.set(System.nanoTime());
            return;
        }
        lose("续租更新行数 " + updated + "，期望 " + ids.size());
    }

    boolean stillHeld() {
        renewIfDue();
        if (held.get() && System.nanoTime() - lastRenewNanos.get() > renewStaleMs * NANOS_PER_MILLI) {
            lose("回写前超过 renewStaleMs 未续租成功");
        }
        return held.get();
    }

    private void lose(String reason) {
        if (held.compareAndSet(true, false)) {
            log.error("总线告警 本批不再持有租约 token={} 原因={}", token, reason);
        }
    }
}
