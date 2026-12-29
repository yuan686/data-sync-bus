package com.datasync.starter.delivery;

import com.datasync.common.envelope.MessageEnvelope;
import com.datasync.starter.entity.OutboxEntry;
import org.junit.jupiter.api.Test;

import java.time.ZoneId;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * 验证 EnvelopeFactory 的行为。
 * @author yuan686
 */
class EnvelopeFactoryTest {

    @Test
    void hydratedIdRowIsPublishedAsFullSnapshot() {
        EnvelopeFactory factory = new EnvelopeFactory("property", "property-service", ZoneId.of("Asia/Shanghai"));
        OutboxEntry row = new OutboxEntry();
        row.setEventId("1");
        row.setTenantId(1L);
        row.setAggregateId(10086L);
        row.setAggregateVersion(2L);
        row.setOp("UPDATE");
        row.setSource("CHANGE");
        row.setPayloadJson("{\"id\":10086,\"name\":\"A\"}");
        row.setSchemaVersion(3);

        MessageEnvelope<Object> envelope = factory.assemble(row);

        assertEquals(MessageEnvelope.SCHEMA_VERSION, envelope.getSchemaVersion());
        assertEquals(Map.of("id", 10086, "name", "A"), envelope.getPayload());
    }

    @Test
    void originalWriterWinsOverRelayProducerWhenAnotherNodeDeliversTheRow() {
        EnvelopeFactory relay = new EnvelopeFactory("property", "central-relay", ZoneId.of("Asia/Shanghai"));
        OutboxEntry row = new OutboxEntry();
        row.setEventId("2");
        row.setTenantId(1L);
        row.setAggregateId(7L);
        row.setAggregateVersion(1L);
        row.setOp("UPDATE");
        row.setSource("CHANGE");
        row.setPayloadJson("{}");
        row.setProducer("order-service");

        assertEquals("order-service", relay.assemble(row).getProducer());

        row.setProducer(null);
        assertEquals("central-relay", relay.assemble(row).getProducer());
    }
}
