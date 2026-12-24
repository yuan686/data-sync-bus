/**
 * 生产端投递、死信与指标。
 *
 * <p>接入方通常只注入 {@link com.datasync.starter.delivery.DeadLetterService}。
 * relay、信封装配与退避策略属于 starter 内部实现。</p>
 */
package com.datasync.starter.delivery;
