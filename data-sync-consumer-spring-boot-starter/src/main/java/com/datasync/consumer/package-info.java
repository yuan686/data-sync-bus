/**
 * 消费端公开接入类型。
 *
 * <p>本包覆盖两类场景：数据同步与消息通知。接入方注册
 * {@link com.datasync.consumer.MirrorDefinition} 写镜像表（数据同步）；
 * 或不写镜像表，只注册 {@link com.datasync.consumer.ChangeHandler} 自行处理变更，
 * 由处理器判断条件并调用接入方自己的站内信、短信、推送等通知渠道（消息通知）。
 * 通知的渠道、模板、收件人与幂等防重不在 starter 内。
 * 按需注入 {@link com.datasync.consumer.DataSyncConsumers} 判断追平，
 * 或注册 {@link com.datasync.consumer.ConsumeLogCallback} 自定义日志。
 * 当前生产端投递完整快照，消费端保持默认 PAYLOAD，不必实现
 * {@link com.datasync.consumer.SnapshotLoader}。</p>
 *
 * <p>{@link com.datasync.consumer.ChangeWriter}、{@link com.datasync.consumer.ConsumerWorker}、
 * {@link com.datasync.consumer.ConsumerFactory}、{@link com.datasync.consumer.ConsumerProperties}、
 * {@link com.datasync.consumer.SyncMetrics} 与 {@link com.datasync.consumer.SyncMeters}
 * 是跨模块复用的稳定扩展入口；其它子包仍属于内部实现。</p>
 */
package com.datasync.consumer;
