package com.datasync.starter.republish;

/**
 * 回填批次状态：TINYINT 数值枚举（0=WAITING 1=RUNNING 2=PAUSED 3=DONE 4=FAILED）。
 *
 * @author yuan686
 */
public enum BatchStatus {

    /** 待执行。 */
    WAITING(0),
    /** 执行中。 */
    RUNNING(1),
    /** 已暂停。 */
    PAUSED(2),
    /** 已完成。 */
    DONE(3),
    /** 连续失败达到上限。 */
    FAILED(4);

    private final int code;

    BatchStatus(int code) {
        this.code = code;
    }

    /** @return 落库用的 TINYINT 值 */
    public int code() {
        return code;
    }

    /**
     * @param code 落库状态值
     * @return 对应状态
     * @throws IllegalArgumentException 未知状态值
     */
    public static BatchStatus of(int code) {
        for (BatchStatus status : values()) {
            if (status.code == code) {
                return status;
            }
        }
        throw new IllegalArgumentException("未知回填批次状态: " + code);
    }
}
