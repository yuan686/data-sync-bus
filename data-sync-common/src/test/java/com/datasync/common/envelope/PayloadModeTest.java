package com.datasync.common.envelope;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * 验证投递模式与信封版本是否匹配。
 */
class PayloadModeTest {

    @Test
    void payloadAcceptsLegacyAndRejectsIdVersion() {
        assertDoesNotThrow(() -> PayloadMode.PAYLOAD.requireCompatible(null));
        assertDoesNotThrow(() -> PayloadMode.PAYLOAD.requireCompatible(MessageEnvelope.SCHEMA_VERSION));
        assertThrows(IllegalArgumentException.class,
                () -> PayloadMode.PAYLOAD.requireCompatible(MessageEnvelope.SCHEMA_VERSION_ID));
    }

    @Test
    void idModeRequiresIdSchemaVersion() {
        assertDoesNotThrow(() -> PayloadMode.ID.requireCompatible(MessageEnvelope.SCHEMA_VERSION_ID));
        assertThrows(IllegalArgumentException.class,
                () -> PayloadMode.ID.requireCompatible(MessageEnvelope.SCHEMA_VERSION));
        assertThrows(IllegalArgumentException.class, () -> PayloadMode.ID.requireCompatible(null));
    }
}
