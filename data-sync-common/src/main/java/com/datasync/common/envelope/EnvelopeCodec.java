package com.datasync.common.envelope;

import com.datasync.common.support.BusConstants;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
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
 *
 * @author yuan686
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

    /**
     * 把信封序列化为 Kafka 消息体。
     *
     * @param envelope 待发送信封，调用方保证非空
     * @return 信封 JSON 文本
     * @throws IllegalArgumentException 序列化失败
     */
    public static String write(MessageEnvelope<?> envelope) {
        return writeValue(envelope, "消息序列化失败 eventId=" + envelope.getEventId());
    }

    /**
     * 把 Kafka 消息体解析为信封。
     *
     * @param json        消息 JSON
     * @param payloadType 快照类型
     * @param <P>         快照类型
     * @return 解析后的信封
     * @throws IllegalArgumentException JSON 无法解析
     */
    public static <P> MessageEnvelope<P> read(String json, Class<P> payloadType) {
        JavaType type = MAPPER.getTypeFactory().constructParametricType(MessageEnvelope.class, payloadType);
        try {
            return MAPPER.readValue(json, type);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("消息解析失败", e);
        }
    }

    /**
     * 事务内或回查后把业务快照序列化为 outbox 的 {@code payload_json}。
     * 与信封共用同一套稳定序列化配置。
     *
     * @param payload 快照对象
     * @return JSON 文本
     * @throws IllegalArgumentException 序列化失败
     */
    public static String writePayload(Object payload) {
        return writeValue(payload, "快照序列化失败");
    }

    /**
     * 构造 DELETE 等场景使用的空快照对象。
     *
     * @param payloadType 快照类型
     * @param <P>         快照类型
     * @return 空对象快照
     * @throws IllegalArgumentException 空对象无法解析为目标类型
     */
    public static <P> P readEmptyPayload(Class<P> payloadType) {
        return readPayload(BusConstants.EMPTY_OBJECT_JSON, payloadType);
    }

    /**
     * 把 outbox / 死信中的 {@code payload_json} 反序列化为快照。
     * 本方法只做内存转换。ID 模式须先由生产端 relay 回查并把完整快照写回 {@code payload_json}。
     *
     * @param json        快照 JSON；为空时返回 {@code null}
     * @param payloadType 快照类型
     * @param <P>         快照类型
     * @return 快照对象
     * @throws IllegalArgumentException JSON 无法解析
     */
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

    /**
     * 按泛型类型解析 outbox 中的 {@code payload_json}，供列表等非对象载荷使用。
     *
     * @param json 快照 JSON；为空时返回 {@code null}
     * @param type 目标类型
     * @param <T>  目标类型
     * @return 解析结果
     * @throws IllegalArgumentException JSON 无法解析
     */
    public static <T> T readPayload(String json, TypeReference<T> type) {
        if (json == null) {
            return null;
        }
        try {
            return MAPPER.readValue(json, type);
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
