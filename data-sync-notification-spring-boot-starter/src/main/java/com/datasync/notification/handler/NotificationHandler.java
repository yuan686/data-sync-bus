package com.datasync.notification.handler;

import com.datasync.consumer.change.Change;

import java.util.function.BiConsumer;

/**
 * 可靠通知的业务入口。框架在一个本地事务中调用 {@link #handle}：
 * 可写自己的业务表/站内通知表，也可通过 {@link NotificationActions} 登记外部通知。
 *
 * <p>不要在处理器内调用短信、推送等远程服务。需要外部发送时只登记动作，
 * 由框架提交后再发送，才能把渠道耗时和不确定结果隔离在业务事务之外。</p>
 *
 * @param <P> 事件携带的载荷类型
 */
public interface NotificationHandler<P> {

    /**
     * @return 稳定订阅身份和消费域
     */
    NotificationSubscription<P> subscription();

    /**
     * 处理一次业务事件。处理器可能因失败而再次被调用，但已经提交成功的事件不会再次进入；
     * 事务失败时本次写入、收件箱和通知动作一起回滚。
     *
     * @param event 被接受的事件
     * @param actions 外部通知登记入口，仅本次事务有效
     */
    void handle(Change<P> event, NotificationActions actions);

    /**
     * 从载荷判断逻辑删除标记，仅影响 {@link Change#isDeleted()}；物理 DELETE 始终为已删除。
     *
     * @param payload 完整载荷
     * @return 是否逻辑删除
     */
    default boolean isDeleted(P payload) {
        return false;
    }

    /**
     * @param subscription 订阅
     * @param handler 处理逻辑
     * @param <P> 载荷类型
     * @return 可注册为 Spring Bean 的处理器
     */
    static <P> NotificationHandler<P> of(NotificationSubscription<P> subscription,
                                         BiConsumer<Change<P>, NotificationActions> handler) {
        return new NotificationHandler<>() {
            @Override
            public NotificationSubscription<P> subscription() {
                return subscription;
            }

            @Override
            public void handle(Change<P> event, NotificationActions actions) {
                handler.accept(event, actions);
            }
        };
    }
}
