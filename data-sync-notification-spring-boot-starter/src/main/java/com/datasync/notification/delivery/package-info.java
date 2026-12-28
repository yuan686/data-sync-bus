/**
 * 外部通知发送与通知意图执行。
 *
 * <p>接入方实现 {@link com.datasync.notification.delivery.NotificationSender} 适配渠道，
 * 接收 {@link com.datasync.notification.delivery.NotificationTask} 并返回
 * {@link com.datasync.notification.delivery.DeliveryResult}；
 * 意图存储与发送执行器属于 starter 内部实现，接入方不要直接依赖。</p>
 */
package com.datasync.notification.delivery;
