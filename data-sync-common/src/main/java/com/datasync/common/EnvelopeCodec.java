package com.datasync.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JavaType;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

/**
 * 消息信封与事务内快照的 JSON 编解码器。
 *
 * <p>刻意不使用业务应用的 ObjectMapper：应用侧可能把 Long 序列化成字符串、
 * 修改日期格式或注册自定义序列化器，而消息格式必须跨服务保持稳定。</p>
 *
 * <p>关闭 FAIL_ON_UNKNOWN_PROPERTIES 使 v2 消费者能读取在途 v1 消息里的
 * seq/rowHash 旧字段（存在但忽略）。</p>
 */
public final class EnvelopeCodec {

    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .addModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .disable(DeserializationFeature.ADJUST_DATES_TO_CONTEXT_TIME_ZONE)
            .build();

    private EnvelopeCodec() {
    }

    public static String write(MessageEnvelope<?> envelope) {
        return writeValue(envelope, "消息序列化失败 eventId=" + envelope.getEventId());
    }

    public static <P> MessageEnvelope<P> read(String json, Class<P> payloadType) {
        JavaType type = MAPPER.getTypeFactory().constructParametricType(MessageEnvelope.class, payloadType);
        try {
            return MAPPER.readValue(json, type);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("消息解析失败", e);
        }
    }

    /** 事务内把业务快照序列化为 outbox 的 payload_json；与信封共用同一套稳定序列化配置。 */
    public static String writePayload(Object payload) {
        return writeValue(payload, "快照序列化失败");
    }

    /** 投递时把 payload_json 反序列化为快照，不回查业务表。 */
    public static <P> P readPayload(String json, Class<P> payloadType) {
        if (json == null) {
            return null;
        }
        try {
            return MAPPER.readValue(json, payloadType);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("快照解析失败", e);
        }
    }

    private static String writeValue(Object value, String message) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException(message, e);
        }
    }
}
