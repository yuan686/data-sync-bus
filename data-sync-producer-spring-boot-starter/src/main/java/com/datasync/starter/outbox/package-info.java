/**
 * 事务内登记变更并写入 outbox。
 *
 * <p>接入方使用 {@link com.datasync.starter.outbox.ChangePublisher}；
 * 已有快照时使用 {@link com.datasync.starter.outbox.ChangeRecorder}。
 * 其余类型属于 starter 内部实现，后续版本可能调整。</p>
 */
package com.datasync.starter.outbox;
