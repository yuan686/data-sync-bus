package com.datasync.starter.config;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * @author yuan686
 */
class SyncPropertiesRelaySelectionTest {

    @Test
    void relayDomainsSelectsDeliveryRoleWithoutDisablingWriting() {
        SyncProperties properties = new SyncProperties();
        properties.setDomains(List.of("orders", "billing"));
        properties.setEnabled(true);
        assertTrue(properties.shouldRelay("orders"));
        assertTrue(properties.shouldRelay("billing"));

        properties.setRelayDomains(List.of("orders"));
        assertTrue(properties.shouldRelay("orders"));
        assertFalse(properties.shouldRelay("billing"));

        properties.setEnabled(false);
        assertFalse(properties.shouldRelay("orders"));
    }

    @Test
    void messageSizeOverrideIsScopedToItsDomain() {
        SyncProperties properties = new SyncProperties();
        properties.setDomains(List.of("orders", "billing"));
        properties.getPublisher().setMaxMessageBytes(200_000);
        properties.setDomainMaxMessageBytes(Map.of("billing", 400_000));

        assertEquals(200_000, properties.forDomain("orders").getPublisher().getMaxMessageBytes());
        assertEquals(400_000, properties.forDomain("billing").getPublisher().getMaxMessageBytes());

        properties.setDomainMaxMessageBytes(Map.of("unknown", 1));
        assertThrows(IllegalStateException.class, properties::validateLimits);
    }

    @Test
    void messageSizeOverrideAlsoAppliesToSingleDomainConfiguration() {
        SyncProperties properties = new SyncProperties();
        properties.setDomain("orders");
        properties.getPublisher().setMaxMessageBytes(200_000);
        properties.setDomainMaxMessageBytes(Map.of("orders", 300_000));
        properties.setKafka(new SyncProperties.Kafka());
        properties.getKafka().setTopic("custom-topic");

        SyncProperties view = properties.forDomain("orders");

        assertEquals(300_000, view.getPublisher().getMaxMessageBytes());
        assertEquals("custom-topic", view.topic("orders"));
        assertEquals(200_000, properties.getPublisher().getMaxMessageBytes(),
                "按域视图不能改写公共配置");
    }
}
