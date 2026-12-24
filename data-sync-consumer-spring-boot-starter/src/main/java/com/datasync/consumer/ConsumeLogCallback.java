package com.datasync.consumer;

/**
 * 消费者监听到消息时的日志回调。starter 默认注册 {@link DefaultConsumeLogCallback}，
 * 接入方注册自己的 Bean 即可自定义日志内容与格式。
 *
 * <p>回调在消费线程上执行，多域开启时同一个 Bean 会被多个消费线程并发调用，实现必须线程安全且不得阻塞；
 * 位点提交失败或重平衡重投时同一条消息可能再次回调，实现需能容忍重复。回调抛出的异常会被忽略并汇总成
 * 一条警告日志，不影响消息写入与位点提交。</p>
 */
@FunctionalInterface
public interface ConsumeLogCallback {

    /** 消息解析并写入成功后逐条调用；失败重试不会重复回调，被跳过的消息不回调。 */
    void onReceived(ConsumedMessage message);

    /**
     * 一批消息处理完成后调用一次，携带本批消息条数与已写入消息的聚合主键。
     * 默认实现为空；{@link DefaultConsumeLogCallback} 会输出本批条数与消息 ID，自定义实现可按需覆盖。
     */
    default void onBatch(ConsumedBatch batch) {
    }
}
