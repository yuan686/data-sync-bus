package com.datasync.starter.config;

import javax.sql.DataSource;
import java.io.PrintWriter;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.logging.Logger;

/**
 * 装配测试用：任何 COUNT 查询都返回 0，不连真实库。
 * @author yuan686
 */
final class CountZeroDataSource implements DataSource {

    @Override
    public Connection getConnection() {
        return proxy(Connection.class, new ConnectionHandler());
    }

    @Override
    public Connection getConnection(String username, String password) {
        return getConnection();
    }

    @Override
    public PrintWriter getLogWriter() {
        return null;
    }

    @Override
    public void setLogWriter(PrintWriter out) {
    }

    @Override
    public void setLoginTimeout(int seconds) {
    }

    @Override
    public int getLoginTimeout() {
        return 0;
    }

    @Override
    public Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw new SQLFeatureNotSupportedException();
    }

    @Override
    public <T> T unwrap(Class<T> iface) throws SQLException {
        throw new SQLException("unwrap");
    }

    @Override
    public boolean isWrapperFor(Class<?> iface) {
        return false;
    }

    private static <T> T proxy(Class<T> type, InvocationHandler handler) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, handler));
    }

    private static final class ConnectionHandler implements InvocationHandler {
        @Override
        public Object invoke(Object proxy, Method method, Object[] args) {
            return switch (method.getName()) {
                case "prepareStatement", "prepareCall" -> proxy(PreparedStatement.class, new StatementHandler());
                case "getAutoCommit" -> true;
                case "isClosed" -> false;
                case "close", "commit", "rollback", "setAutoCommit", "clearWarnings", "setReadOnly" -> null;
                case "isReadOnly" -> false;
                case "getTransactionIsolation" -> Connection.TRANSACTION_READ_COMMITTED;
                case "nativeSQL" -> args[0];
                case "toString" -> "CountZeroConnection";
                default -> defaultValue(method);
            };
        }
    }

    private static final class StatementHandler implements InvocationHandler {
        private ResultSet last;

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) {
            return switch (method.getName()) {
                case "executeQuery" -> last = proxy(ResultSet.class, new CountResultHandler());
                case "execute" -> {
                    last = proxy(ResultSet.class, new CountResultHandler());
                    yield true;
                }
                case "executeUpdate" -> 0;
                case "getResultSet" -> last;
                case "getUpdateCount" -> -1;
                case "getMoreResults" -> false;
                case "close", "clearParameters", "setInt", "setLong", "setString", "setObject",
                     "setTimestamp", "setNull", "addBatch", "clearBatch", "setFetchSize" -> null;
                case "executeBatch" -> new int[0];
                case "toString" -> "CountZeroStatement";
                default -> defaultValue(method);
            };
        }
    }

    private static final class CountResultHandler implements InvocationHandler {
        private boolean consumed;

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) {
            return switch (method.getName()) {
                case "next" -> {
                    if (consumed) {
                        yield false;
                    }
                    consumed = true;
                    yield true;
                }
                case "getInt", "getLong", "getShort", "getByte" -> 0;
                case "getObject" -> 0;
                case "wasNull" -> false;
                case "getMetaData" -> proxy(ResultSetMetaData.class, (p, m, a) -> switch (m.getName()) {
                    case "getColumnCount" -> 1;
                    case "getColumnLabel", "getColumnName" -> "count";
                    default -> defaultValue(m);
                });
                case "close" -> null;
                case "isClosed" -> consumed;
                case "toString" -> "CountZeroResultSet";
                default -> defaultValue(method);
            };
        }
    }

    private static Object defaultValue(Method method) {
        Class<?> type = method.getReturnType();
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) {
            return false;
        }
        if (type == long.class) {
            return 0L;
        }
        if (type == double.class) {
            return 0d;
        }
        if (type == float.class) {
            return 0f;
        }
        return 0;
    }
}
