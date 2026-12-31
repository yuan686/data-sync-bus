package com.datasync.notification;

import com.zaxxer.hikari.HikariDataSource;
import org.springframework.jdbc.core.JdbcTemplate;

import javax.sql.DataSource;
import java.sql.DriverManager;

/**
 * 本机专用测试库，与其它模块的测试库隔离。
 */
public final class NotificationTestDatabase {

    private static final String DATABASE = "dsb_test_notification";

    /** 同一测试 JVM 共享一个池，避免每个测试类各留一份空闲连接把 MySQL 连接数打满。 */
    private static volatile DataSource shared;

    private NotificationTestDatabase() {
    }

    public static DataSource open() {
        DataSource pool = shared;
        if (pool == null) {
            synchronized (NotificationTestDatabase.class) {
                if (shared == null) {
                    shared = create();
                }
                pool = shared;
            }
        }
        return pool;
    }

    private static DataSource create() {
        String user = setting("DSB_TEST_JDBC_USER", "root");
        String password = setting("DSB_TEST_JDBC_PASSWORD", "");
        String base = "jdbc:mysql://127.0.0.1:3306/";
        try (var connection = DriverManager.getConnection(base + "?useSSL=false&allowPublicKeyRetrieval=true",
                user, password); var statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE IF NOT EXISTS `" + DATABASE
                    + "` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci");
        } catch (Exception e) {
            throw new IllegalStateException("连不上本机 MySQL，无法准备测试库 " + DATABASE
                    + "。请设置 DSB_TEST_JDBC_USER / DSB_TEST_JDBC_PASSWORD", e);
        }
        // 高频短连接在 Windows 上会耗尽临时端口（TIME_WAIT 堆积），必须池化
        HikariDataSource dataSource = new HikariDataSource();
        dataSource.setJdbcUrl(base + DATABASE + "?useSSL=false&allowPublicKeyRetrieval=true");
        dataSource.setUsername(user);
        dataSource.setPassword(password);
        dataSource.setMaximumPoolSize(16);
        dataSource.setMinimumIdle(2);
        dataSource.setPoolName("notification-test");
        new JdbcTemplate(dataSource).queryForObject("SELECT 1", Integer.class);
        // 屏蔽 close()：测试里的 Spring 上下文销毁不会把共享池关掉
        return new CloseProofDataSource(dataSource);
    }

    private static final class CloseProofDataSource implements DataSource {

        private final HikariDataSource delegate;

        private CloseProofDataSource(HikariDataSource delegate) {
            this.delegate = delegate;
        }

        @Override
        public java.sql.Connection getConnection() throws java.sql.SQLException {
            return delegate.getConnection();
        }

        @Override
        public java.sql.Connection getConnection(String username, String password) throws java.sql.SQLException {
            return delegate.getConnection(username, password);
        }

        @Override
        public <T> T unwrap(Class<T> iface) throws java.sql.SQLException {
            return delegate.unwrap(iface);
        }

        @Override
        public boolean isWrapperFor(Class<?> iface) throws java.sql.SQLException {
            return delegate.isWrapperFor(iface);
        }

        @Override
        public java.io.PrintWriter getLogWriter() throws java.sql.SQLException {
            return delegate.getLogWriter();
        }

        @Override
        public void setLogWriter(java.io.PrintWriter out) throws java.sql.SQLException {
            delegate.setLogWriter(out);
        }

        @Override
        public void setLoginTimeout(int seconds) throws java.sql.SQLException {
            delegate.setLoginTimeout(seconds);
        }

        @Override
        public int getLoginTimeout() throws java.sql.SQLException {
            return delegate.getLoginTimeout();
        }

        @Override
        public java.util.logging.Logger getParentLogger() throws java.sql.SQLFeatureNotSupportedException {
            return delegate.getParentLogger();
        }

        /** 非接口方法：Spring 按约定推断 destroy method=close 时调用此空实现。 */
        public void close() {
            // 共享池归整个测试 JVM 所有，随上下文销毁而关闭由 JVM 退出兜底
        }
    }

    private static String setting(String name, String fallback) {
        String value = System.getProperty(name.toLowerCase().replace('_', '.'));
        if (value == null || value.isBlank()) {
            value = System.getenv(name);
        }
        return value == null || value.isBlank() ? fallback : value;
    }
}
