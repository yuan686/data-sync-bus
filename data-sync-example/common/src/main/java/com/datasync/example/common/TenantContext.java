package com.datasync.example.common;

/**
 * 当前已认证请求的租户上下文。租户只能由认证过滤器从令牌解析后写入，禁止信任请求参数。
 *
 * @author yuan686
 */
public final class TenantContext {

    private static final ThreadLocal<Long> TENANT_ID = new ThreadLocal<>();

    private TenantContext() {
    }

    /**
     * 绑定当前请求的租户 ID。
     *
     * @param tenantId 认证后的租户 ID
     */
    public static void set(Long tenantId) {
        TENANT_ID.set(tenantId);
    }

    /**
     * 取当前请求的租户 ID。
     *
     * @return 认证后的租户 ID；未认证时返回 null
     */
    public static Long get() {
        return TENANT_ID.get();
    }

    /**
     * 取当前请求的租户 ID，未认证时拒绝访问。
     *
     * @return 认证后的租户 ID
     */
    public static long requireTenantId() {
        Long tenantId = TENANT_ID.get();
        if (tenantId == null) {
            throw new ApiException(ErrorCode.UNAUTHORIZED, "未认证的请求不能访问业务数据");
        }
        return tenantId;
    }

    /**
     * 清理当前线程的租户上下文，防止线程复用导致越权。
     */
    public static void clear() {
        TENANT_ID.remove();
    }
}
