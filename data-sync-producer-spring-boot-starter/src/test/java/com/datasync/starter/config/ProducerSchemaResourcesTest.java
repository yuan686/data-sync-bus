package com.datasync.starter.config;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证 ProducerSchemaResources 的行为。
 * @author yuan686
 */
class ProducerSchemaResourcesTest {

    @Test
    void createScriptsAreOnClasspathAndContainClaimIndex() throws Exception {
        for (String name : new String[]{"002-bus-aggregate-version.sql", "001-bus-outbox.sql",
                "004-bus-dead-letter.sql", "005-bus-republish-batch.sql", "README.md"}) {
            assertTrue(new ClassPathResource("META-INF/data-sync/" + name).exists(), name);
        }
        assertFalse(new ClassPathResource("META-INF/data-sync/007-bus-outbox-claim-index.sql").exists());
        String outbox = new ClassPathResource("META-INF/data-sync/001-bus-outbox.sql")
                .getContentAsString(StandardCharsets.UTF_8);
        assertTrue(outbox.contains("CREATE TABLE"));
        assertTrue(outbox.contains("idx_aggregate_open"));
        assertFalse(outbox.contains("ALTER TABLE"));
        for (String name : new String[]{"002-bus-aggregate-version.sql", "001-bus-outbox.sql",
                "004-bus-dead-letter.sql", "005-bus-republish-batch.sql"}) {
            String sql = new ClassPathResource("META-INF/data-sync/" + name)
                    .getContentAsString(StandardCharsets.UTF_8);
            assertFalse(sql.contains("created_by"), name);
            assertFalse(sql.contains("updated_by"), name);
        }
        String definition = ProducerSchemaInitializer.definition(outbox, "bus_outbox", "001-bus-outbox.sql");
        assertTrue(definition.contains("idx_aggregate_open"));
    }
}
