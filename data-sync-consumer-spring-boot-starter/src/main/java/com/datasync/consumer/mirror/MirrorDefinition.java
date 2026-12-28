package com.datasync.consumer.mirror;

import com.datasync.common.domain.DomainKey;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * 标准镜像表定义：一个数据域注册一个 Bean，总线据此装配消费与写入。
 *
 * <p>{@code table}、{@code key}、至少一个 {@code column}、{@code deleted} 必填。
 * 主键列由消息聚合主键写入，不要在 {@code column} 中重复映射。
 * 总线维护列不能再映射：{@code tenant_id}、{@code is_deleted}、{@code occurred_at}、
 * {@code aggregate_version}、{@code synced_time}。
 * 业务列必须允许 NULL。默认开启 {@code schema-update} 时 {@code ddl} 必填。</p>
 *
 * @param <P> 整行内容
 *
 * @author yuan686
 */
public final class MirrorDefinition<P> {

    public static final String COLUMN_TENANT_ID = "tenant_id";
    public static final String COLUMN_IS_DELETED = "is_deleted";
    public static final String COLUMN_OCCURRED_AT = "occurred_at";
    public static final String COLUMN_AGGREGATE_VERSION = "aggregate_version";
    public static final String COLUMN_SYNCED_TIME = "synced_time";

    /** 由写入器维护的列，业务不能再映射。 */
    private static final Set<String> RESERVED = Set.of(COLUMN_TENANT_ID, COLUMN_IS_DELETED, COLUMN_OCCURRED_AT,
            COLUMN_AGGREGATE_VERSION, COLUMN_SYNCED_TIME);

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

    /**
     * 开始定义一个数据域的镜像表。
     *
     * @param domain 与生产端共用的数据域标识
     * @param <P>    整行内容
     * @return 构建器
     */
    public static <P> Builder<P> of(DomainKey<P> domain) {
        return new Builder<>(domain);
    }

    /** @return 与生产端共用的数据域标识 */
    public DomainKey<P> domain() {
        return domain;
    }

    /** @return 默认镜像表名，可被配置覆盖 */
    public String table() {
        return table;
    }

    /** @return 主键列名，值取消息的聚合主键 */
    public String keyColumn() {
        return keyColumn;
    }

    /** @return 业务列到取值函数的映射，不含主键列和总线维护列 */
    public Map<String, Function<P, Object>> columns() {
        return columns;
    }

    /** @return 从快照读取逻辑删除标记的函数，{@code 1} 表示已删除 */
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

        /**
         * 默认表名，可被配置 {@code domains.{domain}.table} 覆盖。
         *
         * @param table 镜像表名
         * @return 当前构建器
         */
        public Builder<P> table(String table) {
            this.table = table;
            return this;
        }

        /**
         * 主键列，值取消息的聚合主键。
         *
         * @param keyColumn 主键列名
         * @return 当前构建器
         */
        public Builder<P> key(String keyColumn) {
            this.keyColumn = keyColumn;
            return this;
        }

        /**
         * 映射一个业务列。不能映射主键列和总线保留列，列名不能重复。
         *
         * @param name  列名
         * @param value 从快照取值
         * @return 当前构建器
         * @throws IllegalArgumentException 列重复或属于总线维护列
         */
        public Builder<P> column(String name, Function<P, Object> value) {
            if (RESERVED.contains(name) || columns.putIfAbsent(name, value) != null) {
                throw new IllegalArgumentException("数据域 " + domain.name() + " 的列重复或由总线维护：" + name);
            }
            return this;
        }

        /**
         * 整行内容里的逻辑删除标记，{@code 1} 表示已删除。
         *
         * @param deletedFlag 从快照读取删除标记
         * @return 当前构建器
         */
        public Builder<P> deleted(Function<P, Integer> deletedFlag) {
            this.deletedFlag = deletedFlag;
            return this;
        }

        /**
         * 建表脚本的 classpath 路径。默认开启建表时必填；关闭 {@code schema-update} 后可不提供。
         *
         * @param ddl classpath 路径
         * @return 当前构建器
         */
        public Builder<P> ddl(String ddl) {
            this.ddl = ddl;
            return this;
        }

        /**
         * 生成不可变定义。删除标记必填：漏配时业务的逻辑删除不会同步，且运行中没有任何报错。
         *
         * @return 镜像表定义
         * @throws IllegalArgumentException 必填项缺失，或主键列被重复映射
         */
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
