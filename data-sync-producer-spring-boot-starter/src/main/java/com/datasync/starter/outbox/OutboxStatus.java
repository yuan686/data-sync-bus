package com.datasync.starter.outbox;

/**
 * outbox 投递状态（D-07）。保留旧 code 0/1/3 语义，新增 4=INFLIGHT、5=RETRY；
 * 2=MERGED 保留兼容但不再写入。
 *
 * <pre>
 *   PENDING(0) ──claim──▶ INFLIGHT(4) ──send ok──▶ SENT(1)
 *                            ├──可重试失败──▶ RETRY(5) ──到期──▶ PENDING(0)
 *                            ├──不可重试/超限──▶ DEAD(3) ──人工重放──▶ PENDING(0)
 *                            └──lease 超时──▶ PENDING(0)
 * </pre>
 */
public enum OutboxStatus {

    PENDING(0),
    SENT(1),
    /** 废弃：快照语义下每条事实独立，不再合并，仅为历史数据兼容保留。 */
    MERGED(2),
    DEAD(3),
    INFLIGHT(4),
    RETRY(5);

    private final int code;

    OutboxStatus(int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }

    public static OutboxStatus of(int code) {
        for (OutboxStatus status : values()) {
            if (status.code == code) {
                return status;
            }
        }
        throw new IllegalArgumentException("未知 outbox 状态: " + code);
    }
}
