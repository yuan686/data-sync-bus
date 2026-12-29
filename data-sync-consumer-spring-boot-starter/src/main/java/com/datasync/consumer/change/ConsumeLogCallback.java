package com.datasync.consumer.change;

/**
 * 消费者处理成功后的日志回调。starter 默认注册 {@link DefaultConsumeLogCallback}，
 * 接入方注册自己的 Bean 即可自定义日志内容与格式。
 * 本接口只用于日志与观测，不是消息通知入口。业务判断、回调与通知请用 {@link ChangeHandler}，
 * 不要把本接口当作可失败的业务处理入口：
 * 本回调的异常会被忽略，不影响位点提交。
 *
 * <p>回调在消费线程上执行，多域开启时同一个 Bean 会被多个消费线程并发调用，实现必须线程安全且不得阻塞。
 * 位点提交失败或重平衡重投时同一条消息可能再次回调，实现需能容忍重复。回调抛出的异常会被忽略并汇总成
 * 一条警告日志，不影响消息处理与位点提交。</p>
 *
 * <p>回调只应打印业务标识，不得把 payload 中的敏感字段原文写进日志。
 * {@link ConsumedMessage} 不携带原始 JSON。</p>
 *
 * @author yuan686
 */
@FunctionalInterface
public interface ConsumeLogCallback {

    /**
     * 消息解析并处理成功后逐条调用。处理失败的重试不会回调；
     * 位点提交失败或重平衡后同一条消息可能再次送达并再次回调。被跳过的消息不回调。
     */
    void onReceived(ConsumedMessage message);

    /**
     * 一批消息处理完成后调用一次，携带本批消息条数与已写入消息的聚合主键。
     * 默认实现为空；{@link DefaultConsumeLogCallback} 会输出本批条数与消息 ID，自定义实现可按需覆盖。
     */
    default void onBatch(ConsumedBatch batch) {
    }
}
