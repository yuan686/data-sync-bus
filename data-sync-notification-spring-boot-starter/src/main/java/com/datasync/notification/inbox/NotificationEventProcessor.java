package com.datasync.notification.inbox;

import com.datasync.common.envelope.ChangeSource;
import com.datasync.common.envelope.Operation;
import com.datasync.common.support.Validations;
import com.datasync.consumer.change.Change;
import com.datasync.consumer.change.ChangeWriter;
import com.datasync.notification.delivery.NotificationSender;
import com.datasync.notification.handler.NotificationHandler;
import com.datasync.notification.handler.NotificationSubscription;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;

/**
 * 逐条接受事件。Kafka 批中已提交的记录由收件箱挡住，未成功的记录仍在原批中重试。
 */
public final class NotificationEventProcessor<P> implements ChangeWriter<Change<P>> {

    private final NotificationInboxStore store;
    private final NotificationHandler<P> handler;
    private final NotificationSubscription<P> subscription;
    private final boolean includeBackfill;
    private final boolean externalEnabled;

    public NotificationEventProcessor(NotificationInboxStore store, NotificationHandler<P> handler, boolean includeBackfill,
                                  boolean externalEnabled) {
        this.store = store;
        this.handler = handler;
        this.subscription = handler.subscription();
        this.includeBackfill = includeBackfill;
        this.externalEnabled = externalEnabled;
    }

    @Override
    public void upsertBatch(List<Change<P>> changes) {
        for (Change<P> change : changes) {
            upsert(change);
        }
    }

    private void upsert(Change<P> change) {
        store.transaction().executeWithoutResult(status -> {
            if (!store.claim(subscription.name(), subscription.domain().name(), change.getEventId())) {
                return;
            }
            if (!includeBackfill && isBackfill(change)) {
                return;
            }
            List<NotificationInboxStore.PendingAction> actions = new ArrayList<>();
            Set<String> keys = new HashSet<>();
            handler.handle(change, action -> {
                if (!externalEnabled) {
                    throw new IllegalStateException("登记了通知动作，但未注册 NotificationSender 或执行器已关闭");
                }
                Validations.notNull(action, "通知动作不能为空");
                if (!keys.add(action.key())) {
                    throw new IllegalArgumentException("同一事件内通知动作 key 重复：" + action.key());
                }
                String intentId = UUID.randomUUID().toString();
                actions.add(new NotificationInboxStore.PendingAction(intentId, action));
                return intentId;
            });
            if (!actions.isEmpty()) {
                store.enqueue(subscription.name(), subscription.domain().name(), change.getEventId(), actions);
            }
        });
    }

    private static boolean isBackfill(Change<?> change) {
        return change.getSource() == ChangeSource.REPUBLISH || change.getOp() == Operation.SNAPSHOT;
    }
}
