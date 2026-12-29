/**
 * 通知业务入口契约：通知处理器、订阅标识与事务内登记的通知动作。
 *
 * <p>接入方实现 {@link com.datasync.notification.handler.NotificationHandler}，
 * 在 {@code handle} 中写业务数据并通过
 * {@link com.datasync.notification.handler.NotificationActions} 登记外部通知动作
 * （{@link com.datasync.notification.handler.NotificationAction}）。</p>
 */
package com.datasync.notification.handler;
