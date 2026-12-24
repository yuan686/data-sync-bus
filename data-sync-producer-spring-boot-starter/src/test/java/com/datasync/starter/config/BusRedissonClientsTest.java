package com.datasync.starter.config;

import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * 验证 BusRedissonClients 的行为。
 * @author yuan686
 */
class BusRedissonClientsTest {

    @Test
    void rejectsClusterNodes() {
        MockEnvironment environment = new MockEnvironment()
                .withProperty("spring.data.redis.cluster.nodes", "127.0.0.1:6379");
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> BusRedissonClients.create(environment));
        assertTrue(error.getMessage().contains("RedissonClient"));
    }

    @Test
    void rejectsSentinel() {
        MockEnvironment environment = new MockEnvironment()
                .withProperty("spring.data.redis.sentinel.master", "mymaster");
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> BusRedissonClients.create(environment));
        assertTrue(error.getMessage().contains("RedissonClient"));
    }

    @Test
    void rejectsInvalidPort() {
        MockEnvironment environment = new MockEnvironment()
                .withProperty("spring.data.redis.port", "abc");
        IllegalStateException error = assertThrows(IllegalStateException.class,
                () -> BusRedissonClients.create(environment));
        assertTrue(error.getMessage().contains("port"));
    }
}
