package com.datasync.notification.handler;

/**
 * 通知事件责任链句柄。拦截器调用 {@link #proceed()} 继续执行后续拦截器与业务处理器；
 * 不调用则该事件在当前拦截器终止。
 *
 * @author yuan686
 */
public interface NotificationEventChain {

    /** 执行责任链的下一环：后续拦截器，或最终的业务处理器。 */
    void proceed();
}
