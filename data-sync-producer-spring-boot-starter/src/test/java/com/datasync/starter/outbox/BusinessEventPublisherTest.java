package com.datasync.starter.outbox;

import com.datasync.common.domain.DomainKey;
import com.datasync.starter.config.SyncProperties;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

/**
 * @author yuan686
 */
class BusinessEventPublisherTest {

    private static final DomainKey<Object> EVENTS = DomainKey.of("order-events", Object.class);
    private final OutboxWriter writer = mock(OutboxWriter.class);
    private final SyncProperties properties = new SyncProperties();

    @AfterEach
    void clearTransaction() {
        TransactionSynchronizationManager.clear();
    }

    @Test
    void unconfiguredDomainDoesNotRequireATransaction() {
        properties.setDomain("other-domain");

        assertThat(new BusinessEventPublisher(writer, properties)
                .publish(EVENTS, 1L, 100L, Map.of("type", "Ignored"))).isNull();
        verifyNoInteractions(writer);
    }

    @Test
    void disabledInstanceIsSafeToInjectAndNeverWrites() {
        assertThat(BusinessEventPublisher.disabled().publish(EVENTS, 1L, 100L, Map.of("type", "Ignored")))
                .isNull();
        verifyNoInteractions(writer);
    }

    @Test
    void idModeDomainCannotPublishWithoutSnapshotLoader() {
        properties.setDomain("order-events");
        properties.setPayloadMode("ID");

        assertThatThrownBy(() -> new BusinessEventPublisher(writer, properties)
                .publish(EVENTS, 1L, 100L, Map.of("type", "OrderCreated")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("必须使用 PAYLOAD 模式");
        verifyNoInteractions(writer);
    }

    @Test
    void requiresRealTransactionBeforeEncodingOrWriting() {
        properties.setDomain("order-events");

        assertThatThrownBy(() -> new BusinessEventPublisher(writer, properties)
                .publish(EVENTS, 1L, 100L, Map.of("type", "OrderCreated")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("真实事务");
        verifyNoInteractions(writer);
    }
}
