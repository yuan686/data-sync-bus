/**
 * 同步状态、Micrometer 指标与健康检查。
 *
 * <p>接入方读取 {@link com.datasync.consumer.monitoring.SyncStatus} 判断追平，
 * 可通过 {@link com.datasync.consumer.monitoring.SyncMetrics} 观察处理过程；
 * 其余类型属于 starter 内部实现。</p>
 */
package com.datasync.consumer.monitoring;
