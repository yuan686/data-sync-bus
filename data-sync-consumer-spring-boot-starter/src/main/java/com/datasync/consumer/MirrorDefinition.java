package com.datasync.consumer;

import com.datasync.common.DomainKey;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * 标准镜像表定义：一个数据域注册一个 Bean，总线据此装配消费与写入。
 *
 * @param <P> 整行内容
 */
public final class MirrorDefinition<P> {

    /** 由写入器维护的列，业务不能再映射。 */
    private static final Set<String> RESERVED =
            Set.of("tenant_id", "is_deleted", "occurred_at", "aggregate_version", "synced_time");

    private final DomainKey<P> domain;
    private final String table;
    private final String keyColumn;
    private final Map<String, Function<P, Object>> columns;
    private final Function<P, Integer> deletedFlag;
    private final String ddl;

    private MirrorDefinition(Builder<P> builder) {
        this.domain = builder.domain;
        this.table = builder.table;
        this.keyColumn = builder.keyColumn;
        this.columns = Collections.unmodifiableMap(new LinkedHashMap<>(builder.columns));
        this.deletedFlag = builder.deletedFlag;
        this.ddl = builder.ddl;
    }

    public static <P> Builder<P> of(DomainKey<P> domain) {
        return new Builder<>(domain);
    }

    public DomainKey<P> domain() {
        return domain;
    }

    public String table() {
        return table;
    }

    public String keyColumn() {
        return keyColumn;
    }

    public Map<String, Function<P, Object>> columns() {
        return columns;
    }

    public Function<P, Integer> deletedFlag() {
        return deletedFlag;
    }

    /** @return 建表脚本的 classpath 路径，未提供时为空 */
    public String ddl() {
        return ddl;
    }

    public static final class Builder<P> {

        private final DomainKey<P> domain;
        private final Map<String, Function<P, Object>> columns = new LinkedHashMap<>();
        private String table;
        private String keyColumn;
        private Function<P, Integer> deletedFlag;
        private String ddl;

        private Builder(DomainKey<P> domain) {
            this.domain = domain;
        }

        /** 默认表名，可被配置 {@code domains.{domain}.table} 覆盖。 */
        public Builder<P> table(String table) {
            this.table = table;
            return this;
        }

        /** 主键列，值取消息的聚合主键。 */
        public Builder<P> key(String keyColumn) {
            this.keyColumn = keyColumn;
            return this;
        }

        public Builder<P> column(String name, Function<P, Object> value) {
            if (RESERVED.contains(name) || columns.putIfAbsent(name, value) != null) {
                throw new IllegalArgumentException("数据域 " + domain.name() + " 的列重复或由总线维护：" + name);
            }
            return this;
        }

        /** 整行内容里的逻辑删除标记，1 表示已删除。 */
        public Builder<P> deleted(Function<P, Integer> deletedFlag) {
            this.deletedFlag = deletedFlag;
            return this;
        }

        /** 建表脚本的 classpath 路径。默认开启建表时必填；关闭 {@code schema-update} 后可不提供。 */
        public Builder<P> ddl(String ddl) {
            this.ddl = ddl;
            return this;
        }

        /** 删除标记必填：漏配时业务的逻辑删除不会同步，且运行中没有任何报错。 */
        public MirrorDefinition<P> build() {
            if (table == null || keyColumn == null || columns.isEmpty() || deletedFlag == null) {
                throw new IllegalArgumentException("数据域 " + domain.name()
                        + " 的镜像表定义不完整，table、key、column、deleted 必填");
            }
            if (columns.containsKey(keyColumn)) {
                throw new IllegalArgumentException("数据域 " + domain.name() + " 的主键列不需要再映射：" + keyColumn);
            }
            return new MirrorDefinition<>(this);
        }
    }
}
