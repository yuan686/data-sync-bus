package com.datasync.notification.internal;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;
import java.sql.DriverManager;

/**
 * 本机专用测试库，与其它模块的测试库隔离。
 */
public final class NotificationTestDatabase {

    private static final String DATABASE = "dsb_test_notification";

    private NotificationTestDatabase() {
    }

    public static DataSource open() {
        String user = setting("DSB_TEST_JDBC_USER", "root");
        String password = setting("DSB_TEST_JDBC_PASSWORD", "");
        String base = "jdbc:mysql://127.0.0.1:3306/";
        try (var connection = DriverManager.getConnection(base + "?useSSL=false&allowPublicKeyRetrieval=true",
                user, password); var statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE IF NOT EXISTS `" + DATABASE
                    + "` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
        } catch (Exception e) {
            throw new IllegalStateException("连不上本机 MySQL，无法准备测试库 " + DATABASE
                    + "。请设置 DSB_TEST_JDBC_USER / DSB_TEST_JDBC_PASSWORD", e);
        }
        DriverManagerDataSource dataSource = new DriverManagerDataSource(base + DATABASE
                + "?useSSL=false&allowPublicKeyRetrieval=true", user, password);
        new JdbcTemplate(dataSource).queryForObject("SELECT 1", Integer.class);
        return dataSource;
    }

    private static String setting(String name, String fallback) {
        String value = System.getProperty(name.toLowerCase().replace('_', '.'));
        if (value == null || value.isBlank()) {
            value = System.getenv(name);
        }
        return value == null || value.isBlank() ? fallback : value;
    }
}
