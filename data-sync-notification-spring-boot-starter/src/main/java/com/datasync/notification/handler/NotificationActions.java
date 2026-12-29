package com.datasync.notification.handler;

/**
 * 在当前本地事务中登记外部通知动作。动作在此处不会发送，只有业务事务与收件箱提交成功后
 * 才由框架执行。接口实现由框架提供，不要缓存或跨线程传递。
 */
@FunctionalInterface
public interface NotificationActions {

    /**
     * 登记一个待发送动作。同一个事件内 key 必须唯一，重复会将整个业务事务回滚。
     * 返回的意图 ID 可在业务事务提交后用于查询状态或人工处置；事务回滚时该意图不会存在。
     * 需要保留该 ID 时，应随同一事务中的业务记录一起保存，或只写入不涉及秘密的审计字段。
     *
     * @param action 通知动作
     * @return 框架生成的稳定意图 ID，第一次重试前即可确定
     */
    String enqueue(NotificationAction action);
}
