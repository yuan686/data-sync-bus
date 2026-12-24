package com.datasync.starter.republish;

/** 回填批次状态：TINYINT 数值枚举（0=WAITING 1=RUNNING 2=PAUSED 3=DONE 4=FAILED）。 */
public enum BatchStatus {

    WAITING(0), RUNNING(1), PAUSED(2), DONE(3), FAILED(4);

    private final int code;

    BatchStatus(int code) {
        this.code = code;
    }

    public int code() {
        return code;
    }

    public static BatchStatus of(int code) {
        for (BatchStatus status : values()) {
            if (status.code == code) {
                return status;
            }
        }
        throw new IllegalArgumentException("未知回填批次状态: " + code);
    }
}
