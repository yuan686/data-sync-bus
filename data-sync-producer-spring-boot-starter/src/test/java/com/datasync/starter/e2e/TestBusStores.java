package com.datasync.starter.e2e;

import com.datasync.starter.config.ProducerSchemaInitializer;
import org.apache.ibatis.session.SqlSessionFactory;
import org.mybatis.spring.SqlSessionFactoryBean;
import org.mybatis.spring.SqlSessionTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.zaxxer.hikari.HikariDataSource;

import javax.sql.DataSource;
import java.sql.DriverManager;
import java.util.List;

/**
 * E2E 测试装配：本机 MySQL 专用库 + 生产端同款 MyBatis 会话工厂 + 事务模板。
 *
 * @author yuan686
 */
final class TestBusStores {

    private static final String DATABASE = "dsb_test_producer";

    /** 同一测试 JVM 共享一个池，避免每个测试类各留一份空闲连接把 MySQL 连接数打满。 */
    private static volatile DataSource shared;

    private TestBusStores() {
    }

    /** 生产端同款会话工厂：SqlSessionFactoryBean + 内置 Mapper XML 一次注册。 */
    static SqlSessionTemplate template(DataSource dataSource) throws Exception {
        SqlSessionFactoryBean bean = new SqlSessionFactoryBean();
        bean.setDataSource(dataSource);
        SqlSessionFactory factory = bean.getObject();
        if (factory == null) {
            throw new IllegalStateException("创建测试 SqlSessionFactory 失败");
        }
        List.of(com.datasync.starter.mapper.OutboxMapper.class,
                        com.datasync.starter.mapper.AggregateVersionMapper.class,
                        com.datasync.starter.mapper.DeadLetterMapper.class,
                        com.datasync.starter.republish.RepublishMapper.class)
                .forEach(mapper -> {
                    if (!factory.getConfiguration().hasMapper(mapper)) {
                        factory.getConfiguration().addMapper(mapper);
                    }
                });
        return new SqlSessionTemplate(factory);
    }

    /** 准备专用库表结构并返回数据源。 */
    static DataSource producerDataSource() {
        DataSource pool = shared;
        if (pool == null) {
            synchronized (TestBusStores.class) {
                if (shared == null) {
                    shared = createProducerDataSource();
                }
                pool = shared;
            }
        }
        return pool;
    }

    private static DataSource createProducerDataSource() {
        String user = env("DSB_TEST_JDBC_USER", "root");
        String password = env("DSB_TEST_JDBC_PASSWORD", "");
        try (var connection = DriverManager.getConnection(
                "jdbc:mysql://127.0.0.1:3306/?useSSL=false&allowPublicKeyRetrieval=true", user, password);
             var statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE IF NOT EXISTS `" + DATABASE
                    + "` DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci");
        } catch (Exception e) {
            throw new IllegalStateException("连不上本机 MySQL 127.0.0.1:3306，请设置 "
                    + "DSB_TEST_JDBC_USER / DSB_TEST_JDBC_PASSWORD。原因：" + e.getMessage(), e);
        }
        // 高频短连接在 Windows 上会耗尽临时端口（TIME_WAIT 堆积），必须池化
        HikariDataSource dataSource = new HikariDataSource();
        dataSource.setJdbcUrl("jdbc:mysql://127.0.0.1:3306/" + DATABASE
                + "?useSSL=false&allowPublicKeyRetrieval=true");
        dataSource.setUsername(user);
        dataSource.setPassword(password);
        dataSource.setMaximumPoolSize(16);
        dataSource.setMinimumIdle(2);
        dataSource.setPoolName("producer-test");
        ProducerSchemaInitializer.update(new JdbcTemplate(dataSource));
        return dataSource;
    }

    static TransactionTemplate transactionTemplate(DataSource dataSource) {
        return new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }
}
