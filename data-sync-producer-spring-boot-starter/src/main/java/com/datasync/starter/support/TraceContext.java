package com.datasync.starter.support;

import com.datasync.common.support.BusConstants;
import org.slf4j.MDC;

/**
 * 从 MDC 读取当前事务链路的 traceId；空串视为未设置。
 *
 * @author yuan686
 */
public final class TraceContext {

    private TraceContext() {
    }

    /**
     * @return 当前线程 MDC 中的 traceId；不存在或为空白时返回 {@code null}
     */
    public static String traceId() {
        String trace = MDC.get(BusConstants.TRACE_ID_KEY);
        return trace == null || trace.isBlank() ? null : trace;
    }
}
