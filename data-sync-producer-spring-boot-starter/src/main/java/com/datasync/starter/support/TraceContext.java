package com.datasync.starter.support;

import com.datasync.common.support.BusConstants;
import org.slf4j.MDC;

/**
 * 从 MDC 读取当前事务链路的 traceId；空串视为未设置。
 *
 * <p>{@code bus_outbox.trace_id} 与 {@code bus_dead_letter.trace_id} 列宽为 64，
 * 过长的 MDC 值会截断到 64 个字符，避免业务事务提交时因字段超长失败。</p>
 *
 * @author yuan686
 */
public final class TraceContext {

    /** 与 bus_outbox.trace_id / bus_dead_letter.trace_id 的列宽一致。 */
    public static final int MAX_TRACE_ID_LENGTH = 64;

    private TraceContext() {
    }

    /**
     * @return 当前线程 MDC 中的 traceId；不存在或为空白时返回 {@code null}，超过 64 个字符时截断
     */
    public static String traceId() {
        String trace = MDC.get(BusConstants.TRACE_ID_KEY);
        if (trace == null || trace.isBlank()) {
            return null;
        }
        return trace.length() > MAX_TRACE_ID_LENGTH ? trace.substring(0, MAX_TRACE_ID_LENGTH) : trace;
    }
}
