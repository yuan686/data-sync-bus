package com.datasync.starter.outbox;

/**
 * 一条可重试失败的状态回写项：记录主键与相对库时钟的退避毫秒。
 *
 * @author yuan686
 */
public record RetryMark(long id, long delayMs) {
}
