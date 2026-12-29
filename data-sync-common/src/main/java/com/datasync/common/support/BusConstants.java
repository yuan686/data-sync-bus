package com.datasync.common.support;

/**
 * 生产端与消费端共享的默认值与上限。
 *
 * <p>只放跨模块共用、且会一起变化的常量，避免各 starter 散落同义硬编码。</p>
 *
 * @author yuan686
 */
public final class BusConstants {

    /** 按主键批量查询/处理的默认分批大小。 */
    public static final int CHUNK_SIZE = 500;
    /** 单次请求允许的范围主键上限。 */
    public static final int MAX_SCOPE_IDS = 500;
    /** 单批消息/主键数量上限。 */
    public static final int MAX_BATCH_SIZE = 1000;
    /** 消费并发数上限。 */
    public static final int MAX_CONCURRENCY = 64;
    /** 单条消息/任务最大尝试次数上限。 */
    public static final int MAX_ATTEMPTS = 100;
    /** 消费与通知的默认最大尝试次数。 */
    public static final int DEFAULT_MAX_ATTEMPTS = 8;
    /** 消费组、topic 等名称长度上限。 */
    public static final int MAX_NAME_LENGTH = 128;
    /** 失败原因摘要最大长度，与库表错误字段容量一致。 */
    public static final int MAX_ERROR_LENGTH = 500;
    /** 逻辑删除标记：未删除。 */
    public static final int NOT_DELETED = 0;
    /** 逻辑删除标记：已删除。 */
    public static final int DELETED = 1;
    /** 空快照占位 JSON。 */
    public static final String EMPTY_OBJECT_JSON = "{}";
    /** MDC 中链路追踪标识的键名。 */
    public static final String TRACE_ID_KEY = "traceId";

    private BusConstants() {
    }
}
