package com.datasync.starter.outbox;

import com.datasync.common.envelope.Operation;

/**
 * 一条待写入 outbox 的聚合变更：操作类型与已编码 payload。
 *
 * @author yuan686
 */
public record OutboxWrite(Operation op, String payloadJson) {
}
