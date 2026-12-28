/**
 * 消费运行时与内核配置。
 *
 * <p>接入方通常注入 {@link com.datasync.consumer.runtime.DataSyncConsumers} 查询追平状态或启停指定域。
 * {@link com.datasync.consumer.runtime.ConsumerProperties}、消费者工厂与消费线程同时被通知 starter 复用，
 * 属于跨模块扩展入口；其余类型属于 starter 内部实现。</p>
 */
package com.datasync.consumer.runtime;
