package com.datasync.starter.support;

import org.springframework.transaction.support.TransactionSynchronizationManager;

/**
 * 生产端写 outbox 的事务前置校验。
 *
 * @author yuan686
 */
public final class Transactions {

    private static final String ACTIVE_REQUIRED_MESSAGE =
            "写 outbox 必须处于真实事务内，请确保业务行与 outbox 在同一事务中提交";
    private static final String TRANSACTION_REQUIRED_MESSAGE =
            "写 outbox 必须处于真实事务内，请先开启业务事务";

    private Transactions() {
    }

    /**
     * 要求当前线程处于真实 Spring 事务内且同步器已激活。
     *
     * @throws IllegalStateException 不在真实事务内
     */
    public static void requireActive() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()
                || !TransactionSynchronizationManager.isSynchronizationActive()) {
            throw new IllegalStateException(ACTIVE_REQUIRED_MESSAGE);
        }
    }

    /**
     * 只要求当前线程处于真实事务内，不校验同步器；供只依赖事务标记的写入入口使用。
     *
     * @throws IllegalStateException 不在真实事务内
     */
    public static void requireTransactionActive() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException(TRANSACTION_REQUIRED_MESSAGE);
        }
    }
}
