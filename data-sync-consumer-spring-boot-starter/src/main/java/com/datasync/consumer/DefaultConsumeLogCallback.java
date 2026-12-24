package com.datasync.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** 默认消息日志回调：每条消息打一条 info 摘要，每批打本批条数与全部主键，不打印 payload 原文。 */
public class DefaultConsumeLogCallback implements ConsumeLogCallback {

    private static final Logger log = LoggerFactory.getLogger(DefaultConsumeLogCallback.class);

    @Override
    public void onReceived(ConsumedMessage message) {
        Change<?> change = message.change();
        log.info("数据同步 {} → 收到消息 partition={} offset={} key={} eventId={} aggregateId={} tenantId={}"
                        + " aggregateVersion={} op={}",
                message.domain(), message.partition(), message.offset(), message.key(),
                change.getEventId(), change.getId(), change.getTenantId(), change.getAggregateVersion(), change.getOp());
    }

    @Override
    public void onBatch(ConsumedBatch batch) {
        log.info("数据同步 {} → 本批共 {} 条消息，ids={}", batch.domain(), batch.count(), batch.ids());
    }
}
