package com.datasync.example.common;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.MDC;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.core.env.Environment;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;

/**
 * 示例服务的认证过滤器：校验环境变量注入的 Bearer 令牌，并把租户身份写入 {@link TenantContext}。
 *
 * <p>令牌未配置时默认拒绝所有请求，避免示例服务在缺少配置时意外放行。</p>
 *
 * @author yuan686
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class TenantAuthenticationFilter extends OncePerRequestFilter {

    private final Environment environment;

    public TenantAuthenticationFilter(Environment environment) {
        this.environment = environment;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String expectedToken = environment.getProperty("example.auth.token");
        Long tenantId = parseTenantId(environment.getProperty("example.auth.tenant-id"));
        if (!StringUtils.hasText(expectedToken) || tenantId == null) {
            reject(response, "认证配置缺失，拒绝访问");
            return;
        }
        String header = request.getHeader("Authorization");
        String supplied = StringUtils.hasText(header) && header.startsWith("Bearer ")
                ? header.substring(7) : null;
        if (supplied == null || !MessageDigest.isEqual(expectedToken.getBytes(StandardCharsets.UTF_8),
                supplied.getBytes(StandardCharsets.UTF_8))) {
            reject(response, "认证失败或令牌无效");
            return;
        }
        TenantContext.set(tenantId);
        try {
            chain.doFilter(request, response);
        } finally {
            TenantContext.clear();
        }
    }

    private static Long parseTenantId(String raw) {
        if (!StringUtils.hasText(raw)) {
            return null;
        }
        try {
            long value = Long.parseLong(raw.trim());
            return value > 0 ? value : null;
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static void reject(HttpServletResponse response, String message) throws IOException {
        response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
        response.setContentType(MediaType.APPLICATION_JSON_VALUE);
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        String traceId = MDC.get("traceId");
        if (traceId != null) {
            response.setHeader("traceId", traceId);
        }
        response.getWriter().write("{\"success\":false,\"code\":\"UNAUTHORIZED\",\"message\":"
                + jsonString(message) + ",\"data\":null,\"traceId\":"
                + (traceId == null ? "null" : jsonString(traceId)) + "}");
    }

    /** 最小 JSON 字符串转义，避免 MDC 中的链路标识或文案破坏响应 JSON。 */
    private static String jsonString(String value) {
        StringBuilder out = new StringBuilder(value.length() + 2).append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        out.append(String.format("\\u%04x", (int) c));
                    } else {
                        out.append(c);
                    }
                }
            }
        }
        return out.append('"').toString();
    }
}
