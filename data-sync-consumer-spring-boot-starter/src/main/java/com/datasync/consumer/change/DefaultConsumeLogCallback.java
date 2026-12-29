package com.datasync.consumer.change;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 默认消息日志回调：每批打一条 info 摘要并列出本批消息 ID，单条明细只在 debug 输出，不打印 payload 原文。
 *
 * @author yuan686
 */
public class DefaultConsumeLogCallback implements ConsumeLogCallback {

    private static final Logger log = LoggerFactory.getLogger(DefaultConsumeLogCallback.class);

    @Override
    public void onReceived(ConsumedMessage message) {
        if (!log.isDebugEnabled()) {
            return;
        }
        Change<?> change = message.change();
        log.debug("数据同步 {} → 收到消息 partition={} offset={} key={} eventId={} aggregateId={} tenantId={}"
                        + " aggregateVersion={} op={}",
                message.domain(), message.partition(), message.offset(), message.key(),
                change.getEventId(), change.getId(), change.getTenantId(), change.getAggregateVersion(), change.getOp());
    }

    @Override
    public void onBatch(ConsumedBatch batch) {
        log.info("数据同步 {} → 本批共 {} 条消息，ids={}", batch.domain(), batch.count(), batch.ids());
    }
}
