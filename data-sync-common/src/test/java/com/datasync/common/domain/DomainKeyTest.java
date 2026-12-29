package com.datasync.common.domain;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * 验证 DomainKey 的行为。
 * @author yuan686
 */
class DomainKeyTest {

    @Test
    void rejectsNamesThatDoNotFitTopicOrColumn() {
        assertEquals("asset-category", DomainKey.of("asset-category", String.class).name());
        assertEquals("bus.v1.asset-category", DomainKey.defaultTopic("asset-category"));
        assertThrows(IllegalArgumentException.class, () -> DomainKey.of(null, String.class));
        assertThrows(IllegalArgumentException.class, () -> DomainKey.of("资产", String.class));
        assertThrows(IllegalArgumentException.class, () -> DomainKey.of("a".repeat(33), String.class));
    }
}
