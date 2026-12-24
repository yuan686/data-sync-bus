package com.datasync.consumer;

/**
 * 同步状态。业务入口按 {@link #isCaughtUp()} 判断下游表是否已完整。
 *
 * <p>追平是本仓库业务特定设计，非业界标准（D-08）。首次接入和重建时从未追平开始，
 * 到达启动时记下的末尾位置后变为已追平，之后不再变回；正常重启启动即已追平。
 * 字段 volatile 是因为消费线程写、业务线程与指标线程读。</p>
 */
public class SyncStatus {

    private volatile boolean caughtUp;

    private volatile long lag = -1;

    private volatile int consecutiveFailures;

    private volatile String lastError;

    /**
     * 下游表是否已完整。为 false 时依赖全集的逻辑不能执行。
     *
     * @return 是否已追平
     */
    public boolean isCaughtUp() {
        return caughtUp;
    }

    /**
     * @return 本实例所分配分区未消费的消息条数之和，未知为 -1
     */
    public long getLag() {
        return lag;
    }

    /**
     * @return 连续写入失败次数
     */
    public int getConsecutiveFailures() {
        return consecutiveFailures;
    }

    /**
     * @return 最近一次失败原因
     */
    public String getLastError() {
        return lastError;
    }

    /** 消费线程到达追平目标后调用；业务侧只读 {@link #isCaughtUp()}。 */
    public void markCaughtUp() {
        caughtUp = true;
    }

    public void setLag(long lag) {
        this.lag = lag;
    }

    public void onSuccess() {
        consecutiveFailures = 0;
    }

    /**
     * 记录一次失败并把连续失败次数加一。
     *
     * @param error 失败原因摘要
     * @return 自增后的连续失败次数
     */
    public int onFailure(String error) {
        lastError = error;
        return ++consecutiveFailures;
    }
}
