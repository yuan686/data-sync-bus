package com.datasync.notification.runtime;

import com.datasync.notification.delivery.NotificationIntentStore;

/**
 * 通知意图的查询与人工处置入口。接入方应挂到自己的鉴权和审计边界内。
 */
public final class NotificationService {

    private final NotificationIntentStore store;

    public NotificationService(NotificationIntentStore store) {
        this.store = store;
    }

    /**
     * @param intentId 通知意图 ID
     * @return 通知意图当前状态，不存在时返回 null
     */
    public String status(String intentId) {
        return store.status(intentId);
    }

    /**
     * 人工确认失败或结果不明的动作已经处理，不再自动发送，并释放同排序键后续动作。
     * 该操作不发送消息，也不能反推此前是否已送达。
     *
     * @param intentId 通知意图 ID
     * @return 是否成功流转
     */
    public boolean resolve(String intentId) {
        return store.resolve(intentId);
    }

    /**
     * 取消尚未发送的动作并释放同排序键后续动作。发送中和结果不明的动作需先对账再用
     * {@link #resolve(String)} 处理；取消永远不会发送消息。
     *
     * @param intentId 通知意图 ID
     * @return 是否成功取消
     */
    public boolean cancel(String intentId) {
        return store.cancel(intentId);
    }
}
