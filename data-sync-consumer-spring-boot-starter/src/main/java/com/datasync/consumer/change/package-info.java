/**
 * 变更模型与消费处理扩展点。
 *
 * <p>{@link com.datasync.consumer.change.Change} 是消息解析后的不可变整行快照。
 * 接入方实现 {@link com.datasync.consumer.change.ChangeHandler} 自定义处理变更
 * （消息通知场景），或实现 {@link com.datasync.consumer.change.ChangeWriter} 接管写入；
 * 消息日志通过 {@link com.datasync.consumer.change.ConsumeLogCallback} 定制。</p>
 */
package com.datasync.consumer.change;
