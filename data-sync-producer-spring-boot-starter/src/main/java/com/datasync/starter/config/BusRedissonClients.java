package com.datasync.starter.config;

import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.redisson.config.SingleServerConfig;
import org.springframework.core.env.Environment;
import org.springframework.util.StringUtils;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;

/**
 * 按 Spring Redis 配置创建单机 Redisson。集群、哨兵或接入方已有客户端时不走这里。
 *
 * @author yuan686
 */
final class BusRedissonClients {

    private BusRedissonClients() {
    }

    static RedissonClient create(Environment environment) {
        rejectUnsupportedTopology(environment);
        Config config = new Config();
        SingleServerConfig server = config.useSingleServer();
        String url = firstProperty(environment, "spring.data.redis.url", "spring.redis.url", null);
        if (StringUtils.hasText(url)) {
            applyUrl(server, url);
        } else {
            applyHost(server, environment);
        }
        RedissonClient client = Redisson.create(config);
        try {
            client.getBucket("bus:startup").isExists();
            return client;
        } catch (RuntimeException e) {
            client.shutdown();
            throw new IllegalStateException("开启 relay 无法连接 Redis，请检查 spring.data.redis，或自行提供 RedissonClient", e);
        }
    }

    private static void applyHost(SingleServerConfig server, Environment environment) {
        String host = firstProperty(environment, "spring.data.redis.host", "spring.redis.host", "127.0.0.1");
        int port = parsePort(firstProperty(environment, "spring.data.redis.port", "spring.redis.port", "6379"));
        boolean ssl = Boolean.parseBoolean(firstProperty(environment,
                "spring.data.redis.ssl.enabled", "spring.redis.ssl", "false"));
        server.setAddress((ssl ? "rediss://" : "redis://") + host + ":" + port);
        String username = firstProperty(environment, "spring.data.redis.username", "spring.redis.username", null);
        if (StringUtils.hasText(username)) {
            server.setUsername(username);
        }
        String password = firstProperty(environment, "spring.data.redis.password", "spring.redis.password", null);
        if (StringUtils.hasText(password)) {
            server.setPassword(password);
        }
        String database = firstProperty(environment, "spring.data.redis.database", "spring.redis.database", "0");
        server.setDatabase(parseDatabase(database));
    }

    private static void applyUrl(SingleServerConfig server, String url) {
        URI uri;
        try {
            uri = URI.create(url);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("spring.data.redis.url 不是合法地址", e);
        }
        String scheme = uri.getScheme();
        if (!"redis".equalsIgnoreCase(scheme) && !"rediss".equalsIgnoreCase(scheme)) {
            throw new IllegalStateException("spring.data.redis.url 只支持 redis:// 或 rediss://");
        }
        if (!StringUtils.hasText(uri.getHost())) {
            throw new IllegalStateException("spring.data.redis.url 缺少主机");
        }
        int port = uri.getPort() > 0 ? uri.getPort() : 6379;
        server.setAddress(scheme.toLowerCase() + "://" + uri.getHost() + ":" + port);
        if (StringUtils.hasText(uri.getUserInfo())) {
            String[] parts = uri.getUserInfo().split(":", 2);
            if (parts.length == 2) {
                if (StringUtils.hasText(parts[0])) {
                    server.setUsername(decode(parts[0]));
                }
                server.setPassword(decode(parts[1]));
            } else {
                server.setPassword(decode(parts[0]));
            }
        }
        String path = uri.getPath();
        if (StringUtils.hasText(path) && path.length() > 1) {
            server.setDatabase(parseDatabase(path.substring(1)));
        }
    }

    private static void rejectUnsupportedTopology(Environment environment) {
        if (hasProperty(environment, "spring.data.redis.cluster.nodes", "spring.redis.cluster.nodes")
                || hasProperty(environment, "spring.data.redis.sentinel.master", "spring.redis.sentinel.master")) {
            throw new IllegalStateException("检测到 Redis 集群或哨兵配置，请自行提供 RedissonClient");
        }
    }

    private static boolean hasProperty(Environment environment, String primary, String fallback) {
        return StringUtils.hasText(environment.getProperty(primary))
                || StringUtils.hasText(environment.getProperty(fallback));
    }

    private static int parsePort(String value) {
        try {
            int port = Integer.parseInt(value);
            if (port <= 0 || port > 65535) {
                throw new IllegalStateException("spring.data.redis.port 超出范围");
            }
            return port;
        } catch (NumberFormatException e) {
            throw new IllegalStateException("spring.data.redis.port 不是合法端口", e);
        }
    }

    private static int parseDatabase(String value) {
        try {
            int database = Integer.parseInt(value);
            if (database < 0) {
                throw new IllegalStateException("spring.data.redis.database 不能为负数");
            }
            return database;
        } catch (NumberFormatException e) {
            throw new IllegalStateException("spring.data.redis.database 不是合法库号", e);
        }
    }

    /** 仅解码 %XX，不把 URL 中的 '+' 当作空格（URLDecoder 的表单语义不适用 Redis URL）。 */
    private static String decode(String value) {
        if (value.indexOf('%') < 0) {
            return value;
        }
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(value.length());
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '%' && i + 2 < value.length()) {
                int hi = Character.digit(value.charAt(i + 1), 16);
                int lo = Character.digit(value.charAt(i + 2), 16);
                if (hi >= 0 && lo >= 0) {
                    bytes.write((hi << 4) | lo);
                    i += 2;
                    continue;
                }
            }
            bytes.writeBytes(String.valueOf(c).getBytes(StandardCharsets.UTF_8));
        }
        return bytes.toString(StandardCharsets.UTF_8);
    }

    private static String firstProperty(Environment environment, String primary, String fallback, String defaultValue) {
        String value = environment.getProperty(primary);
        if (!StringUtils.hasText(value)) {
            value = environment.getProperty(fallback);
        }
        return StringUtils.hasText(value) ? value : defaultValue;
    }
}
