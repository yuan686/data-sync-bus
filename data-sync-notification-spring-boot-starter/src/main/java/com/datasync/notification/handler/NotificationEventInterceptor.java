package com.datasync.notification.handler;

import com.datasync.consumer.change.Change;

/**
 * 通知事件责任链节点。按 Spring {@code @Order} 排序依次执行，位于本地事务内、
 * 收件箱领取之后、业务处理器之前；调用 {@code chain.proceed()} 继续后续拦截器与
 * {@link NotificationHandler}，不调用则本事件在此终止（收件箱已登记为已消费，不会重放）。
 *
 * <p>适合做过滤、限流跳过、审计等横切逻辑。拦截器必须快速且不能抛出受检异常；
 * 抛出的运行时异常会回滚本次事务并触发事件重投。</p>
 *
 * @author yuan686
 */
public interface NotificationEventInterceptor {

    /**
     * 处理一个事件。
     *
     * @param event 已通过收件箱领取的事件
     * @param chain 责任链句柄，调用 {@code proceed()} 放行
     */
    void intercept(Change<?> event, NotificationEventChain chain);
}
