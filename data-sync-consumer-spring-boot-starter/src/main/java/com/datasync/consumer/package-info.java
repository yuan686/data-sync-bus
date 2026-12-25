/**
 * 消费端公开接入类型。
 *
 * <p>接入方注册 {@link com.datasync.consumer.MirrorDefinition} 写镜像表，
 * 或不写镜像表，只注册 {@link com.datasync.consumer.ChangeHandler} 自行处理变更。
 * 按需注入 {@link com.datasync.consumer.DataSyncConsumers} 判断追平，
 * 或注册 {@link com.datasync.consumer.ConsumeLogCallback} 自定义日志。
 * 当前生产端投递完整快照，消费端保持默认 PAYLOAD，不必实现
 * {@link com.datasync.consumer.SnapshotLoader}。</p>
 */
package com.datasync.consumer;
