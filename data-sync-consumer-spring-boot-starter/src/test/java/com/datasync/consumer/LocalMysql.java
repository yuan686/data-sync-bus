package com.datasync.consumer;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;
import java.sql.DriverManager;
import java.util.Set;

/**
 * 只连本机 127.0.0.1:3306 的专用测试库。账号密码来自环境变量或系统属性。
 * @author yuan686
 */
public final class LocalMysql {

    public static final String CONSUMER_DB = "dsb_test_consumer";
    private static final Set<String> ALLOWED = Set.of(CONSUMER_DB);

    private LocalMysql() {
    }

    public static DataSource openConsumer() {
        return open(CONSUMER_DB);
    }

    public static DataSource open(String database) {
        if (!ALLOWED.contains(database)) {
            throw new IllegalArgumentException("测试只允许专用库 " + ALLOWED + "，拒绝 " + database);
        }
        String user = credential("DSB_TEST_JDBC_USER", "dsb.test.jdbc.user", "root");
        String password = credential("DSB_TEST_JDBC_PASSWORD", "dsb.test.jdbc.password", "");
        String admin = "jdbc:mysql://127.0.0.1:3306/?useSSL=false&allowPublicKeyRetrieval=true";
        try (var connection = DriverManager.getConnection(admin, user, password);
             var statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE IF NOT EXISTS `" + database
                    + "` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci");
        } catch (Exception e) {
            throw new IllegalStateException("连不上本机 MySQL 127.0.0.1:3306，无法准备测试库 " + database
                    + "。请设置环境变量 DSB_TEST_JDBC_USER / DSB_TEST_JDBC_PASSWORD。原因：" + e.getMessage(), e);
        }
        DriverManagerDataSource dataSource = new DriverManagerDataSource(
                "jdbc:mysql://127.0.0.1:3306/" + database + "?useSSL=false&allowPublicKeyRetrieval=true",
                user, password);
        new JdbcTemplate(dataSource).queryForObject("SELECT 1", Integer.class);
        return dataSource;
    }

    private static String credential(String env, String property, String fallback) {
        String value = System.getProperty(property);
        if (value == null || value.isBlank()) {
            value = System.getenv(env);
        }
        return value == null || value.isBlank() ? fallback : value;
    }
}
