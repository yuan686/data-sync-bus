# data-sync-bus

主数据下发总线（Spring Boot Starter）。

> 生产者在业务事务内把变更登记到 outbox：PAYLOAD 写入完整快照，ID 模式只登记主键。starter 内置的有界轮询 relay 按聚合分片把完整快照投递到 Kafka；消费者订阅 MQ。默认按聚合版本幂等写入自己的镜像表；也可把某域配成 `writer=custom`，不落镜像表，由接入方自行判断或回调。

本仓库不实现任何业务，只把上面这件事封装成可复用的组件，让业务服务不必重复实现 outbox、重试、死信、回填、幂等消费与追平判断。

## 特性

- **事务内 outbox**：业务写业务表，同一事务内登记变更；starter 在同一事务内生成事件 ID、递增聚合版本。PAYLOAD 写入完整快照；ID 模式只登记主键，提交后由 relay 回查完整快照。事务回滚时业务数据与 outbox 一起回滚，不产生消息。
- **按聚合分片投递**：每个分片一个工作线程，Redisson 分片锁竞争归属，`SELECT ... FOR UPDATE SKIP LOCKED` 领取，`aggregateId` 作为 Kafka key，保证同聚合有序。
- **有界重试与死信**：可重试失败按指数退避 + 抖动重试；不可重试错误或重试超限进入死信表并保留原 `event_id`，支持人工重放。
- **分块全量回填**：按「租户 → 范围 → 主键」三级游标分页读取当前快照，批量写 outbox 重发，支持定时/手动批次、速率控制、夜间窗口、背压与失败上限。
- **消费端幂等写入**：默认接入方只声明 `MirrorDefinition`，starter 完成订阅、整批写入、按 `aggregate_version` 版本条件更新、位点提交、失败退避、建表补列与追平状态，不需要 inbox 表或消费端死信表。需要不落库的自定义处理时，把该域 `writer` 设为 `custom` 并注册 `ChangeHandler`。
- **可观测**：Micrometer 指标（outbox lag / pending / dead / 消费 lag / 连续失败 / 端到端时延等）、「总线告警」日志、可选健康检查项与消息日志回调。

## 技术栈与运行要求

| 项 | 要求 |
|---|---|
| JDK | 21（编译 `--release 21`） |
| Spring Boot | 3.5.x（父 POM 为 `spring-boot-starter-parent:3.5.16`） |
| Maven | 3.9+ |
| 数据库 | MySQL 8（`bus_outbox.payload_json` 使用 `json` 类型、领取依赖 `SKIP LOCKED`、写入依赖 `ON DUPLICATE KEY UPDATE`） |
| Kafka | 生产端依赖 `kafka-clients`；消费端依赖 Kafka 订阅 |
| Redis | 仅生产端开启 relay/回填/清理时必需（Redisson 分片锁、广播唤醒）；只写 outbox 模式可不连 Redis |
| 其它 | 消费端使用 JDBC 写镜像表，不需要 Redis 与 MyBatis-Plus |

## 模块

```
data-sync-bus/
├── data-sync-common/                             共享契约：MessageEnvelope（v2）、Operation、ChangeSource、PayloadMode、EnvelopeCodec、重发 DTO
├── data-sync-producer-spring-boot-starter/       生产端 Starter：事务内 outbox、relay 投递、死信重放、全量回填、清理、监控（自动装配）
├── data-sync-consumer-spring-boot-starter/       消费端 Starter：订阅、镜像表幂等写入或自定义处理、追平、建表补列、状态与指标（自动装配）
└── data-sync-example/                            生产者示例与消费者示例，不发布
```

依赖方向单向：`producer-starter → common`，`consumer-starter → common`；生产端与消费端互不依赖，示例模块按角色分别依赖对应 starter。

| 制品 | 用途 | 主要传递依赖 |
|---|---|---|
| `io.github.yuan686:data-sync-common` | 线协议与共享 DTO | jackson-databind、jackson-datatype-jsr310、swagger-annotations-jakarta、jakarta.validation-api |
| `io.github.yuan686:data-sync-producer-spring-boot-starter` | 生产端 | spring-boot-autoconfigure、spring-tx、mybatis-plus-core/annotation、mybatis-spring、redisson、kafka-clients、micrometer-core、spring-boot-actuator |
| `io.github.yuan686:data-sync-consumer-spring-boot-starter` | 消费端 | spring-boot-autoconfigure、spring-jdbc、kafka-clients、micrometer-core、spring-boot-actuator |

两个 starter 都不包含数据库驱动与连接池，由接入工程自行提供（如 `mysql-connector-j`、HikariCP/`spring-boot-starter-jdbc`）。

## 架构与流程

```
业务事务                                   starter                                      consumer-starter
┌────────────────────┐          ┌──────────────────────────────────┐          ┌──────────────────────────────┐
│ 写业务主表          │          │ 每分片线程：Redisson 分片锁        │          │ 单线程拉取（批）              │
│ record(snapshot)   │          │ → SELECT … SKIP LOCKED 领取        │          │ 解析信封 → Change.of          │
│ 写完整快照 + 版本   │─────────▶│ → key=aggregateId 发送 Kafka       │──MQ────▶│ 按版本条件写镜像表            │
│ 写 bus_outbox      │  提交后   │ → 成功/可重试/不可重试 分类推进     │          │ 成功后 commitSync 位点        │
└─────────┬──────────┘  Redisson └──────────────────────────────────┘          └──────────────────────────────┘
          │ 同一事务      广播唤醒
          ▼
  bus_outbox(status=0) + bus_aggregate_version(version+1)
```

- 线协议 topic 默认 `bus.v1.{domain}`，PAYLOAD 与 ID 模式相同，消息 key 为 `aggregateId`。Kafka 消息都带完整快照。
- 投递语义：对外统一表述为 **at-least-once + 消费端幂等 = effectively-once**；不声称端到端 exactly-once。同聚合有序由 Kafka key + `aggregate_version` 保证，不追求跨聚合全局顺序。

## 快速开始（运行示例）

仓库自带一对可独立运行的生产者/消费者示例服务，默认连接本机 MySQL（3306）、Redis（6379）、Kafka（9092）。示例 `application.yml` 中数据源默认 `root/123456`、库名 `example_producer` / `example_consumer`，请按本机环境调整。

```bash
# 1. 安装到本地仓库
mvn clean install

# 2. 创建示例业务表（示例已开 bus.schema-update=true，总线表会自动建）
mysql -uroot -p123456 example_producer < data-sync-example/producer/src/main/resources/ddl/example_product.sql
mysql -uroot -p123456 example_producer < data-sync-example/producer/src/main/resources/ddl/example_product_detail.sql

# 3. 先启动消费者（端口 9991），再启动生产者（端口 9992）
mvn -pl data-sync-example/consumer -am spring-boot:run
mvn -pl data-sync-example/producer -am spring-boot:run

# 4. 发布一条商品变更（PAYLOAD）和一条详情变更（ID）
curl -X POST http://127.0.0.1:9992/api/v1/products \
  -H 'Content-Type: application/json' \
  -d '{"id":1001,"tenantId":1,"name":"无线鼠标","price":89.00,"counter":0}'
curl -X POST http://127.0.0.1:9992/api/v1/product-details \
  -H 'Content-Type: application/json' \
  -d '{"id":2001,"tenantId":1,"productId":1001,"title":"无线鼠标详情","content":"静音微动，续航 12 个月。"}'

# 5. 查询消费端镜像表
curl http://127.0.0.1:9991/api/v1/products
curl http://127.0.0.1:9991/api/v1/product-details
```

示例覆盖的联调场景、接口清单与验证 SQL 见下文「示例模块」章节与 `data-sync-example/README.md`。

---

# 生产端 Starter 接入指南

生产端 Starter 负责「业务事务内记录变更 → 可靠投递 Kafka」，并附带死信重放与全量回填能力。

## 1. 引入依赖

```xml
<dependency>
    <groupId>io.github.yuan686</groupId>
    <artifactId>data-sync-producer-spring-boot-starter</artifactId>
    <version>1.0.1</version>
</dependency>
```

接入工程需要提供：`DataSource`、MyBatis（或 MyBatis-Plus，starter 内置依赖 MyBatis-Plus 注解与 `mybatis-spring`）、Spring 事务管理器。

## 2. 开启配置

生产端有两级开关：

| 模式 | 配置 | 装配内容 | 额外要求 |
|---|---|---|---|
| 只写 outbox | `bus.outbox.enabled=true` | outbox 写入、`ChangePublisher`/`ChangeRecorder`/`DomainRegistry` | 只需数据源；Redis、Kafka 可不配 |
| 完整模式 | `bus.enabled=true` | 写入 + relay 投递 + 回填 + 清理 + 监控 | 需要 Kafka 与 Redis（或自备 `RedissonClient`） |

单域用 `bus.domain`，多域用 `bus.domains`，两者互斥。最小配置示例：

```yaml
spring:
  application:
    name: product-service
  datasource:
    url: jdbc:mysql://127.0.0.1:3306/product?useSSL=false
    username: root
    password: ${DB_PASSWORD}
  data:
    redis:
      host: 127.0.0.1
      port: 6379

bus:
  enabled: true
  domains:
    - example-product
  kafka:
    bootstrap-servers: 127.0.0.1:9092
  # schema-update: true            # 默认 false，生产建议手工执行 DDL
  # producer: product-service      # 默认取 spring.application.name
  # publisher:
  #   worker-id: 1                 # 多实例部署建议每实例唯一（0~2047）
```

说明：

- 定时任务由 starter 自带调度器执行，接入方**不需要** `@EnableScheduling`，也不会顶掉接入方的默认调度器。
- Kafka `Producer<String, String>`、`RedissonClient` 缺少时由 starter 自动创建；接入方已有同类型 Bean 时复用。
  - 自动创建 Kafka Producer 时固定 `enable.idempotence=true`、`acks=all`、`linger.ms=20`、`delivery.timeout.ms=30000` 等默认值，`bus.kafka.properties` 可在其上覆盖。
  - 自动创建 Redisson 仅支持单机（读取 `spring.data.redis.*`）；集群/哨兵请自行提供 `RedissonClient` Bean。
- 两个开关都关闭时，`DisabledBusAutoConfiguration` 仍提供空实现的 `ChangePublisher`、`ChangeRecorder`、`DomainRegistry`，业务代码可直接注入、调用无副作用。
- 总线开启但 `DomainRegistry.recorder(domain)` 传入未配置的域时，不记录并输出「总线告警」日志，避免域名写错后变更无声丢失。

## 3. 定义数据域

### 3.1 定义域标识与快照类型

在业务共享模块中用 `DomainKey` 定义域与整行快照类型，生产端与消费端共用。快照类型与 ORM 实体分开，**禁止直接下发 ORM 实体**。

```java
@Data
public class ExampleProduct {
    public static final DomainKey<ExampleProduct> PRODUCT =
            DomainKey.of("example-product", ExampleProduct.class);

    private Long id;
    private Long tenantId;
    private String name;
    private BigDecimal price;
    private Integer counter;
    private LocalDateTime changedAt;
    private Integer isDeleted;
}
```

`DomainKey` 约束：域名只允许字母、数字、下划线、中划线，最长 32 位，需与 `bus.domain`/`bus.domains` 一致。

### 3.2 租户级数据域（推荐）

多数主数据按租户下发。继承 `TenantDataDomain<P>`，让业务 Mapper 继承 `TenantSnapshotReader<P>` 并实现四条查询即可：

```java
@Component
class ExampleProductDomain extends TenantDataDomain<ExampleProduct> {
    ExampleProductDomain(ProductMapper mapper) {
        super(ExampleProduct.PRODUCT, mapper, ExampleProduct::getId);
    }
}
```

```java
@Mapper
public interface ProductMapper extends TenantSnapshotReader<ExampleProduct> {
    // 业务自有 Mapper 方法 ...
}
```

```xml
<select id="selectSnapshots" resultType="com.datasync.example.producer.bus.ExampleProduct">
    SELECT id, tenant_id, name, price, counter, changed_at, is_deleted
    FROM example_product
    WHERE id IN
    <foreach collection="ids" item="id" open="(" separator="," close=")">#{id}</foreach>
</select>

<select id="selectNextTenant" resultType="java.lang.Long">
    SELECT MIN(tenant_id) FROM example_product
    <if test="afterTenantId != null">WHERE tenant_id &gt; #{afterTenantId}</if>
</select>

<select id="selectIdPage" resultType="java.lang.Long">
    SELECT id FROM example_product WHERE tenant_id = #{tenantId}
    <if test="afterId != null">AND id &gt; #{afterId}</if>
    ORDER BY id LIMIT #{limit}
</select>

<select id="countRows" resultType="java.lang.Long">
    SELECT COUNT(*) FROM example_product
    <if test="tenantId != null">WHERE tenant_id = #{tenantId}</if>
</select>
```

约定：

- `selectSnapshots` **必须能读到已逻辑删除的行**（按主键查整行，不要带 `is_deleted=0` 过滤），查不到的主键不返回。
- 四条查询运行在调用方事务/回填线程内，必须同数据源、只读、无远程调用。
- 若业务启用了 MyBatis-Plus 租户插件，回填线程没有登录上下文，Mapper 方法需标注 `@InterceptorIgnore(tenantLine = "true")`。
- `selectSnapshots` 接收的主键集合由 starter 按 500 分批，Mapper 内部无需再分批。

### 3.3 自定义范围的数据域

需要按「租户 → 范围（如项目）→ 主键」三级回填时，直接实现 `DataDomain<P>`：

```java
public interface DataDomain<P> {
    String domain();                                                        // 与 bus.domain 一致
    Map<Long, P> loadSnapshot(Collection<Long> ids);                        // 同事务读整行（含逻辑删行）
    Long nextTenant(Long afterTenantId);                                    // 大于 afterTenantId 的最小租户
    Long nextScope(Long tenantId, Long afterScopeId, Collection<Long> scopeIds);
    List<Long> pageIds(Long tenantId, Long scopeId, Long afterId, int limit);
    long count(Long tenantId, Collection<Long> scopeIds);                   // 进度估算，可非精确
}
```

`TenantDataDomain` 即 `DataDomain` 的租户级实现（范围固定为租户自身，传入非空 `scopeIds` 会拒绝）。

## 4. 在业务事务内发布变更

主 API 是 `ChangePublisher`：

```java
@Service
public class ProductService {
    private final ProductMapper mapper;
    private final ChangePublisher publisher;

    @Transactional(rollbackFor = Exception.class)
    public void update(long id, long tenantId, ProductWriteRequest request) {
        mapper.update(toEntity(request));
        publisher.publish(ExampleProduct.PRODUCT, tenantId, List.of(id), Operation.UPDATE);
    }

    @Transactional(rollbackFor = Exception.class)
    public void delete(long id, long tenantId) {
        mapper.logicalDelete(id, tenantId);
        publisher.delete(ExampleProduct.PRODUCT, tenantId, List.of(id));
    }
}
```

规则与行为：

- **必须先写业务表，再发布，且处于同一个真实事务内**；没有真实事务会抛 `IllegalStateException`，业务行与 outbox 同事务提交/回滚。
- `publish(key, tenantId, ids, op)` 只接受 `CREATE` 或 `UPDATE`；删除用 `delete(key, tenantId, ids)`（消息 payload 为空对象，不要求业务行仍存在）。
- 发布的主键应是本事务改过或锁住的行。starter 会在事务 `beforeCommit` 阶段按主键升序锁版本行。PAYLOAD 再调用 `loadSnapshot` 读取最终快照（同一事务内可见未提交变更）后写入 `bus_outbox`；ID 模式只登记主键，`payload_json` 为 `{}`，不在事务内读取完整快照。提交后 relay 回调该域 `loadSnapshot`，把完整快照写入 Kafka 消息。
- 同一事务内同一 `(domain, aggregate_id, source)` 合并为一条 outbox：多次登记合并操作类型（最后一次为 `DELETE` 则为 `DELETE`，否则含 `CREATE` 为 `CREATE`，其余为 `UPDATE`）。
- 同一事务内同一聚合的 `tenantId` 必须一致，否则抛 `BusinessException`。
- 主键去重并按升序分批（每批 500）锁版本，降低并发死锁概率；空集合直接忽略。
- 单条快照序列化后超过 `bus.publisher.max-message-bytes`（默认 200KB）会在事务内抛 `BusinessException`。
- 如果快照超过上限或字段较多，优先评估该域改用 ID 模式，避免在业务事务内读取并序列化大快照；提交后由 starter 回查完整行再投递。其余场景再评估是否只下发必要业务快照字段，而不是简单调大阈值。

已有现成快照、不想再查库时，可直接使用 `ChangeRecorder`：

```java
recorder.record(tenantId, aggregateId, Operation.UPDATE, snapshot);      // 显式传快照
recorder.record(tenantId, Map<Long, P> snapshots, Operation.UPDATE);      // 批量
recorder.record(tenantId, aggregateId, Operation.UPDATE, id -> load(id)); // 事务内 loader 重载
```

`ChangeRecorder` 也可直接注入（默认域为 `bus.domain`/`bus.domains[0]`）；多域场景按域取用：`registry.recorder(domainName)`。`ChangeRecorder` 无需对应 `DataDomain`，但快照同样必须在事务内真实可用；`loader` 只读、同数据源、无远程调用。

## 5. 手动全量重发（回填）

starter 提供库 API，**不定义 HTTP 路径**，由接入业务服务暴露接口并按登录上下文传入租户（租户不得信任客户端入参）：

```java
@RestController
public class RepublishController {
    private final DomainRegistry registry;

    @PostMapping("/api/v1/republish")
    public RepublishBatchView create(@RequestBody RepublishCommand cmd) {
        RepublishRequest request = new RepublishRequest();
        request.setDomain("example-product");
        request.setNightOnly(false);          // 默认 true（仅夜间窗口执行）
        // request.setScopeIds(...);          // 可选，最多 500 个
        return registry.republishService("example-product").createManual(cmd.tenantId(), request);
    }

    @GetMapping("/api/v1/republish/{batchId}")
    public RepublishBatchView get(@PathVariable long batchId, @RequestParam long tenantId) {
        RepublishQuery query = new RepublishQuery();
        query.setBatchId(batchId);
        query.setDomain("example-product");
        return registry.republishService("example-product").get(tenantId, query);
    }
}
```

行为：

- `createManual` 立即建 `WAITING` 批次并同步估算 `totalCount`（只用于进度展示）；`nightOnly` 为 true 的批次只在 `bus.republish.window-start ~ window-end` 内执行，窗口外处于 `PAUSED`。
- 回填执行器按 `bus.republish.*` 的速率、分页、背压、预算推进：按「租户 → 范围 → 主键」游标处理。PAYLOAD 调用 `DataDomain.loadSnapshot` 读当前整行后写 outbox；ID 模式只登记主键。随后都由 relay 投递完整快照（`op=SNAPSHOT`、`source=REPUBLISH`、版本继续递增）并推进游标。
- 手动批次优先于定时批次；同批次页面写入失败会记录失败次数，连续失败达到 `max-fail-count` 置 `FAILED`，否则下次从游标继续。
- 快照窗口内同进程出现实时 `CHANGE` 的聚合由 `RealtimeOverrideTracker` 跳过（实时流覆盖快照）；跨实例由消费端版本条件兜底。
- 批次状态：`WAITING(0)`、`RUNNING(1)`、`PAUSED(2)`、`DONE(3)`、`FAILED(4)`；进入终态写入 `finished_time`。
- 定时批次：`bus.republish.enabled=true` 时按 `cron` 尝试建批，但已有未完成定时批次或距上一个完成不足 `interval-days` 天时不建。
- 重发事件与实时事件共用同一 outbox 与 relay；`event_id` 每次回填新生成。

## 6. 死信查看与人工重放

不可重试错误或重试超限的事件进入 `bus_dead_letter`，同时对应 outbox 行置 `DEAD` 且逻辑删除。

```java
List<DeadLetter> letters = deadLetterService.listPending("example-product", 100); // limit 自动限制到 1~1000
boolean ok = deadLetterService.replay(letter.getId());
```

- 重放保留原 `event_id`：原 outbox 行仍在（按 `event_id` 匹配，含终态逻辑删行）则原地复位为 `PENDING`、`attempts=0`、`is_deleted=0` 并清空租约/错误；原行已被物理清理则按死信快照重建一行。
- 重放幂等：`replay_status != 0` 返回 `false`。
- 重建行依赖 `SnowflakeIdGenerator`（或 `event_id` 为数字），可通过自定义 `SnowflakeIdGenerator` Bean 接入自有发号器。

## 7. 生产端表与建表

生产库需要 4 张表，脚本在 `producer-starter` 的 `META-INF/data-sync/` 下，是生产端 DDL 的唯一来源：

| 表 | 脚本 | 用途 |
|---|---|---|
| `bus_aggregate_version` | `002-bus-aggregate-version.sql` | 同聚合事务内版本计数；写入前按主键升序锁行 |
| `bus_outbox` | `001-bus-outbox.sql` | 事务内事件与 relay 领取队列 |
| `bus_dead_letter` | `004-bus-dead-letter.sql` | 不可重试或重试超限事件，保留原 `event_id` |
| `bus_republish_batch` | `005-bus-republish-batch.sql` | 分块回填批次与游标 |

**新库执行顺序**：`002` → `001` → `004` → `005`（版本表被 outbox 写入依赖）。各表均含 `created_time` / `updated_time` 与 `is_deleted`，字符集 `utf8mb4`。创建人、更新人由接入方业务表自行保存。

默认 `bus.schema-update=false`：启动不执行 DDL，需接入方按顺序手工执行脚本（可从 starter jar 内 `META-INF/data-sync/` 取出）。设为 `true` 时启动仅自动创建缺失的表（已有表跳过，不补列不补索引），需要 `DataSource` 与默认库（JDBC URL 指定库名）及 DDL 权限。`bus.outbox.enabled=true` 与 `bus.enabled=true` 两种模式下 `bus.schema-update` 都生效。starter 自动注册自身 Mapper 接口并加载同包同名 XML，无需额外 `@MapperScan`。

## 8. 生产端运行机制

### 8.1 事务内写入

1. 业务调用 `publish`/`delete`/`record`。
2. 事务 `beforeCommit`：按主键升序向 `bus_aggregate_version` 占位并 `FOR UPDATE` 锁行（不存在先插入），再统一 `version + 1` 取回新版本。
3. PAYLOAD 锁版本后再读最终快照（`loadSnapshot` / `loader` / 显式快照）；ID 模式跳过读快照，只保留聚合主键。
4. 生成雪花 `event_id`（同时是 outbox `id`），计算分片 `shard = Math.floorMod(aggregateId, shardCount)`，写入 `bus_outbox`（`status=0 PENDING`，`schema_version=2` 或 ID 模式 `3`，`trace_id` 取事务线程 MDC 的 `traceId`，`producer` 取配置或 `spring.application.name`）。ID 模式的 outbox `schema_version=3` 只标记待回查；投递到 Kafka 的信封仍是 `schemaVersion=2` 完整快照。
5. 事务 `afterCommit`：进程内信号 + Redisson 频道广播 `bus:outbox:{domain}` 唤醒本域 relay；广播失败仅告警，兜底靠轮询扫描。事务回滚不通知。

### 8.2 relay 投递

- 每个分片一个线程（默认 8 分片），先用 Redisson 分片锁 `bus:relay:{domain}:{shard}` 竞争归属（看门狗自动续期），再领取。
- 领取条件：`domain=? AND shard=? AND status IN (0,5) AND is_deleted=0 AND next_attempt_at<=NOW(3)`，按 `aggregate_id, aggregate_version, id` 排序，`LIMIT batch-size FOR UPDATE SKIP LOCKED`，并置 `INFLIGHT(4)` + `claim_token` + `lease_until`。
- ID 模式领取后、发送前，relay 按主键批量调用该域 `DataDomain.loadSnapshot`，把完整快照填进待发送消息。`DELETE` 不回查。回查失败或缺行按可重试失败处理，不会把空 payload 投到 Kafka。
- 同一聚合只允许更小未完成版本先发，保证同聚合严格按版本顺序；毒消息通过 `next_attempt_at` 隔离，不阻塞队头。
- 发送：`key=aggregateId`、`value=EnvelopeCodec` 序列化的信封；`flush()` 期间按 `renew-interval-ms` 续租，租约保留失败（`renew-stale-ms`）则本轮不回写。
- 结果分类：
  - **成功** → `SENT(1)`，同语句置 `is_deleted=1`，记录 `sent_time`。
  - **可重试**（超时、网络抖动、Broker 暂时不可用等）→ `RETRY(5)`，`attempts+1`，`next_attempt_at = 数据库当前时间 + min(base·2^(attempts-1), max) ± jitter`；若 `attempts > max-attempts` 则转死信。
  - **不可重试**（`RecordTooLargeException`、`SerializationException`、`IllegalArgumentException`、`UnknownTopicOrPartitionException`、`InvalidTopicException`、`TopicAuthorizationException`、预检超过 `max-message-bytes`、信封组装失败等）→ `DEAD(3)`，同语句置 `is_deleted=1`，同事务写 `bus_dead_letter`（保留原 `event_id` 与完整 payload），输出「总线告警」日志。
- 投递状态码：`0=PENDING 1=SENT 2=MERGED(保留兼容、不写入) 3=DEAD 4=INFLIGHT 5=RETRY`。
- 调度器每 5 秒扫描过期 `INFLIGHT` 租约并回收为 `PENDING(0)`，兜底线程崩溃导致的永久占用。

### 8.3 清理

- 进入终态（`SENT`/`DEAD`）即逻辑删除（`is_deleted=1`），保留窗口内不物理删除。
- `bus.cleanup` 默认开启，按 cron 加 Redisson 分布式锁分批逻辑删除：过期 outbox 已处理行（按 `created_time` 与 `retain-days`）、已处理死信（`replay_status<>0`，按 `dead-retain-days`）、`DONE` 批次（按 `finished_time` 与 `batch-retain-days`）；每轮最多 100 批。
- 物理清理当前仅保留开关 `bus.cleanup.physical-purge-enabled`（默认 `false`，**尚未实现**），作为需单独授权的运维动作。

### 8.4 可观测

- 指标前缀默认 `bus`（`bus.metrics-prefix`），需要 `MeterRegistry`（无则指标为空实现，不影响功能）：
  - `{prefix}.outbox.pending{domain}`：未投递行数
  - `{prefix}.outbox.lag.seconds{domain}`：最老未投递事件年龄（秒）
  - `{prefix}.outbox.dead{domain}`：死信条数
  - `{prefix}.sent{domain}` / `{prefix}.retry{domain}` / `{prefix}.dead{domain}`：投递成功 / 可重试失败 / 进入死信计数
- 调度器每秒执行一次监控与回填 tick；lag 超 `alert-pending-seconds`、存在死信、待发送重试次数达到 `alert-retry-count` 时输出 `ERROR` 级「总线告警」日志。

## 9. 生产端配置项

前缀 `bus`。所有阈值都是可配置默认值，不代表权威取值，上线前请按自身 SLO 评估回填。

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `bus.enabled` | `false` | 完整模式总开关（写入 + relay + 回填 + 清理 + 监控） |
| `bus.outbox.enabled` | `false` | 只写 outbox 模式开关（Redisson/Kafka 可不配） |
| `bus.domain` | - | 单域域名；与 `bus.domains` 互斥；开启任一模式后必填其一 |
| `bus.domains` | - | 多域域名列表；与 `bus.domain` 互斥 |
| `bus.producer` | `spring.application.name` | 写入消息信封的 `producer` 字段 |
| `bus.metrics-prefix` | `bus` | 指标前缀 |
| `bus.schema-update` | `false` | 启动创建缺失的生产端总线表，已有表跳过 |
| `bus.payload-mode` | `PAYLOAD` | 单域默认投递模式：`PAYLOAD` 或 `ID` |
| `bus.domain-payload-modes.<domain>` | - | 多域按域覆盖投递模式 |
| `bus.kafka.bootstrap-servers` | - | Kafka 地址；完整模式必填 |
| `bus.kafka.topic` | 按域名推导 | 仅单域生效；默认 `bus.v1.{domain}` |
| `bus.kafka.properties` | 空 | 覆盖/追加 Kafka Producer 原生配置 |
| `bus.publisher.batch-size` | `500` | 单次领取批量，1~1000 |
| `bus.publisher.shard-count` | `8` | 分片数，必须 > 0；多实例同域须保持一致 |
| `bus.publisher.lease-ms` | `45000` | INFLIGHT 行租约；必须 >= `delivery.timeout.ms + 5000` |
| `bus.publisher.renew-interval-ms` | `500` | 租约续租间隔；满足 `0 < renew < lease/2` |
| `bus.publisher.renew-stale-ms` | `2000` | 续租判定失租阈值；满足 `renew-interval < stale < lease` |
| `bus.publisher.scan-interval-ms` | `1000` | 兜底轮询间隔 |
| `bus.publisher.stop-wait-ms` | `35000` | 停机等待在途发送时间 |
| `bus.publisher.max-message-bytes` | `204800` | 快照/信封单条字节上限（200KB） |
| `bus.publisher.base-backoff-ms` | `1000` | 重试退避基数 |
| `bus.publisher.max-backoff-ms` | `30000` | 重试退避上限 |
| `bus.publisher.jitter-ratio` | `0.2` | 退避抖动比例，0~1 |
| `bus.publisher.max-attempts` | `10` | 最大尝试次数，超过转死信 |
| `bus.publisher.stats-interval-ms` | `10000` | 预留（当前未生效） |
| `bus.publisher.alert-retry-count` | `5` | 待发送重试次数告警阈值 |
| `bus.publisher.alert-pending-seconds` | `10` | outbox lag 告警阈值（秒） |
| `bus.publisher.notify-topic` | `bus:outbox:{domain}` | Redisson 广播唤醒频道 |
| `bus.publisher.worker-id` | 随机 | 雪花机器号 0~2047；多实例建议显式唯一 |
| `bus.republish.enabled` | `false` | 是否按 cron 自动创建定期回填批次 |
| `bus.republish.cron` | `0 0 1 * * ?` | 定期建批 cron（时区取 `zone`） |
| `bus.republish.zone` | `Asia/Shanghai` | 回填时区（window/cron/批次时间） |
| `bus.republish.interval-days` | `30` | 定期批次最小间隔天数 |
| `bus.republish.rate-per-second` | `50` | 回填速率（行/秒） |
| `bus.republish.page-size` | `1000` | 每页读取主键数，1~1000 |
| `bus.republish.snapshot-window-ms` | `1000` | 实时覆盖 tracker 窗口（正确性不依赖它） |
| `bus.republish.window-start` | `01:00` | 夜间窗口开始 |
| `bus.republish.window-end` | `07:00` | 夜间窗口结束（start 晚于 end 表示跨天） |
| `bus.republish.backpressure` | `5000` | REPUBLISH 未投递行达到该值暂停回填 |
| `bus.republish.max-fail-count` | `3` | 批次连续失败上限，达到置 FAILED |
| `bus.republish.run-budget-ms` | `60000` | 单次 tick 执行时间预算 |
| `bus.republish.lock-key` | `bus:republish:{domain}` | 回填执行锁键 |
| `bus.cleanup.enabled` | `true` | 是否执行清理 |
| `bus.cleanup.cron` | `0 30 3 * * ?` | 清理 cron（时区取 `bus.republish.zone`） |
| `bus.cleanup.retain-days` | `7` | outbox 已处理行保留天数 |
| `bus.cleanup.dead-retain-days` | `30` | 已处理死信保留天数 |
| `bus.cleanup.batch-size` | `5000` | 每批清理行数 |
| `bus.cleanup.batch-retain-days` | `180` | `DONE` 批次保留天数 |
| `bus.cleanup.physical-purge-enabled` | `false` | 预留的物理清理开关（当前未实现） |
| `bus.cleanup.lock-key` | `bus:cleanup:{domain}` | 清理锁键 |

启动校验会在启动阶段直接失败并给出明确原因，例如缺少 `bus.domain(s)`、domain/domains 同时配置、`lease-ms` 小于 `delivery.timeout.ms + 5000`、续租区间非法、`batch-size`/`page-size`/退避参数越界等。

## 10. 生产端扩展点

### 10.1 扩展点总览

| 扩展点 | 方式 | 是否可替换默认实现 | 说明 |
|---|---|---|---|
| 数据域查询 | 实现 `DataDomain<P>` 或继承 `TenantDataDomain<P>` 并注册为 Bean | 必须提供（完整模式每个域一个） | 按主键快照、回填遍历都走这一入口 |
| 租户级读取 SQL | Mapper 继承 `TenantSnapshotReader<P>`，写 4 条查询 | 必须提供（使用 `TenantDataDomain` 时） | 与 `TenantDataDomain` 配套 |
| 快照显式登记 | 注入 `ChangeRecorder` | 可选 | 已有快照不重查；支持 batch 与事务内 loader |
| 雪花 ID | 自定义 `SnowflakeIdGenerator` Bean | 是（`@ConditionalOnMissingBean`） | 接入自有发号服务；位布局需保持兼容（时间戳左移 23 位） |
| Kafka Producer | 自定义 `Producer<String, String>` Bean | 是（`@ConditionalOnMissingBean`） | 复用已有 Producer（含自定义安全配置/拦截器） |
| Redis 客户端 | 自定义 `RedissonClient` Bean | 是（`@ConditionalOnMissingBean`） | 集群、哨兵、密码、自定义编解码时自行提供 |
| 事务模板 | 自定义 `TransactionTemplate` Bean | 是（`@ConditionalOnMissingBean`） | 默认按容器 `PlatformTransactionManager` 创建，需绑定 outbox 所在数据源 |
| 死信服务 | 自定义 `DeadLetterService` Bean | 是（`@ConditionalOnMissingBean`） | 覆盖默认重放逻辑需保持原 `event_id` 与幂等 |
| 指标 | 提供 `MeterRegistry` Bean | 可选 | 接入 Micrometer（如 Prometheus）后自动注册生产端指标 |
| 投递模式 | `bus.payload-mode` / `bus.domain-payload-modes.<domain>` | 配置 | 按域选择 PAYLOAD 或 ID 模式 |
| 多域 | `bus.domains` + 多个 `DataDomain` Bean | 配置 | 每域独立的 relay、回填、清理、锁与 topic |
| 重发/死信接口 | 在业务服务暴露 HTTP 接口，调用 `DomainRegistry.republishService(domain)`、`DeadLetterService` | 业务自建 | Starter 不定义 HTTP 路径；租户从登录上下文取得 |

### 10.2 场景一：接入新数据域

1. 在共享契约模块定义 `DomainKey<P>` 与快照类型 `P`（消费端复用同一类与字段名）。
2. 提供 `DataDomain<P>` Bean（租户级继承 `TenantDataDomain`，Mapper 继承 `TenantSnapshotReader`）。
3. `bus.domains` 追加域名（单域改 `bus.domain`），若替换投递模式配 `bus.domain-payload-modes.{domain}`。
4. 消费端注册对应 `MirrorDefinition` Bean 并开启 `data-sync.consumer.domains.{domain}.enabled=true`；两端域名与 topic 必须一致。消费端保持默认 PAYLOAD，直接使用 Kafka 中的完整快照。
5. 需要回填时，该域自动获得独立的回填/清理/锁键。

### 10.3 场景二：已有快照不重新查库

`ChangePublisher` 会重新走 `DataDomain.loadSnapshot`；业务已经把整行读出来时用 `ChangeRecorder` 避免二次查询：

```java
@Transactional(rollbackFor = Exception.class)
public void updateProduct(long id, long tenantId, ProductWriteRequest request) {
    ProductEntity entity = toEntity(request);
    mapper.update(entity);
    // 已有现成快照，直接显式登记；事务提交前仍会锁版本、生成 eventId 写 outbox
    recorder.record(tenantId, id, Operation.UPDATE, toSnapshot(entity));
}
```

迁移期若快照构造逻辑暂时复用业务查询，可用事务内 loader 重载（loader 只读、同数据源、无远程调用）：

```java
recorder.record(tenantId, id, Operation.UPDATE, snapshotId -> mapper.selectSnapshotById(snapshotId));
```

批量场景用 `record(tenantId, Map<Long, P>, Operation)`，一次传入同事务内的全部快照。

### 10.4 场景三：自有发号器 / 集群 Redis / 已有 Kafka Producer

三个 Bean 都是 `@ConditionalOnMissingBean`，接入方声明后 starter 不再自动创建：

```java
@Configuration
public class ProducerExtensions {

    /** 接入自有发号服务：实现 nextId() 即可，位布局需与清理/回填假设兼容（时间戳左移 23 位）。 */
    @Bean
    SnowflakeIdGenerator snowflakeIdGenerator() {
        return new SnowflakeIdGenerator(7); // 或包装自有发号客户端
    }

    /** 集群/哨兵/自定义编解码 Redis：自动创建仅支持单机 spring.data.redis.*。 */
    @Bean(destroyMethod = "shutdown")
    RedissonClient redissonClient() {
        Config config = new Config();
        config.useClusterServers().addNodeAddress("redis://10.0.0.1:6379", "redis://10.0.0.2:6379");
        return Redisson.create(config);
    }

    /** 复用已有 Kafka Producer（String key/value）；需自行配置 acks=all、幂等、超时等。 */
    @Bean(destroyMethod = "close")
    Producer<String, String> kafkaProducer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "kafka1:9092,kafka2:9092");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new KafkaProducer<>(props);
    }
}
```

注意：`MessageDispatcher` 固定以 `String` key/value 发送并调用 `flush()`，自定义 Producer 的序列化器必须是 String 类型且保持 `delivery.timeout.ms` 与 `bus.publisher.lease-ms` 的约束关系；容器内存在多个 `Producer<String, String>` Bean 时按类型注入会冲突，请只声明一个或使用 `@Primary`。

自定义 `TransactionTemplate` 用于域工厂创建的非 Bean 组件（relay 状态推进、回填页写入）显式划定事务边界：默认按容器 `PlatformTransactionManager` 创建；若覆盖，必须绑定 outbox 表所在数据源，否则这些写入与业务事务可能落在不同数据源。

### 10.5 场景四：扩展或接管死信重放

需要自定义人工重放流程（如批量重放、审批、忽略标记）时，提供自己的 `DeadLetterService` Bean（或在其外层做业务封装，直接注入默认 Bean 调用 `listPending`/`replay` 也可）：

```java
@Bean
DeadLetterService deadLetterService(DeadLetterMapper mapper, OutboxStore outboxStore,
                                   SnowflakeIdGenerator ids, SyncProperties properties) {
    return new DeadLetterService(mapper, outboxStore, ids, properties.getPublisher().getShardCount());
}
```

约束：重放必须复用原 `event_id`、保持幂等（`replay_status != 0` 不重复处理），且复位后的行需满足 relay 的领取条件（`status=PENDING`、`is_deleted=0`、`next_attempt_at<=NOW(3)`、正确的 `shard`）。

### 10.6 场景五：多域与分区范围回填

- 多域：`bus.domains` 列出全部域名，每个域一个 `DataDomain` Bean；topic、广播频道、分片锁、回填锁、清理锁都按 `{domain}` 隔离，`bus.kafka.topic` 在多域下不生效。
- 分区范围回填：实现 `DataDomain<P>`，在 `nextScope`/`pageIds`/`count` 中按业务范围（如项目）遍历；`RepublishRequest.scopeIds` 传入范围主键（最多 500 个），`count` 在 `scopeIds` 非空时必须按范围统计，`TenantDataDomain` 不支持范围限定会拒绝。

### 10.7 场景六：按域切换 ID 模式

`bus.domain-payload-modes.<domain>: ID` 后，该域事务内只把主键写入 outbox（`payload_json={}`）。提交后 relay 回调该域 `DataDomain.loadSnapshot`，把完整快照放进 Kafka。消费端与 PAYLOAD 模式相同，直接写镜像，不需要回查生产端。同一进程可以按域混用两种模式。ID 模式适合快照较大、不宜放进业务事务的场景。

### 10.8 生产端不可扩展的边界

- 没有自定义 relay 传输通道的 SPI；替换 Kafka 只能通过自定义 `Producer<String, String>` Bean，不能替换领取/重试/状态推进逻辑。
- `ChangePublisher`、`ChangeRecorder`、`DomainRegistry` 在总线开启时由 starter 无条件装配，不支持以同类型 Bean 覆盖；只能通过配置、`DataDomain`/`Producer` 等上游 Bean 影响行为。
- 重试次数、退避、租约、分片数、清理保留窗口等只能通过 `bus.*` 配置调整，没有自定义策略类；物理清理未实现。
- starter 不提供 HTTP 接口，重发/死信/批次查询必须由接入服务按自身鉴权与租户归属规则暴露。

---

# 消费端 Starter 接入指南

消费端 Starter 负责「订阅 MQ → 按版本幂等写入镜像表（或交给自定义处理）→ 维护追平状态」。默认接入方声明镜像表定义并开启域；不需要落库时改配 `writer=custom` 并注册 `ChangeHandler`。

## 1. 引入依赖

```xml
<dependency>
    <groupId>io.github.yuan686</groupId>
    <artifactId>data-sync-consumer-spring-boot-starter</artifactId>
    <version>1.0.1</version>
</dependency>
```

引入这一个依赖即可，不需要额外引入其他消费端模块或手工组装消费线程/写入器。默认 `writer=jdbc` 时接入工程需要提供 `DataSource` 与 JDBC 驱动；某域 `writer=custom` 且该域不写镜像表时，该域不要求数据源。不需要 Redis。

## 2. 声明数据域与镜像表

每个域注册一个 `MirrorDefinition<P>` Bean：

```java
@Configuration
public class ExampleConsumerConfiguration {

    @Bean
    MirrorDefinition<ExampleProduct> exampleProductMirror() {
        return MirrorDefinition.of(ExampleProduct.PRODUCT)
                .table("mirror_example_product")
                .key("product_id")
                .column("product_name", ExampleProduct::getName)
                .column("price", ExampleProduct::getPrice)
                .column("counter", ExampleProduct::getCounter)
                .column("changed_at", ExampleProduct::getChangedAt)
                .deleted(ExampleProduct::getIsDeleted)
                .ddl("bus/mirror_example_product.sql")
                .build();
    }
}
```

`MirrorDefinition` 规则：

- `table`、`key`、至少一个 `column`、`deleted` 必填，漏配在 `build()` 时直接失败；`deleted` 表示整行内容里的逻辑删除标记（1 表示已删除）。
- `key` 列由消息聚合主键写入，**不要在 `column` 中重复映射主键列**。
- 由总线维护的列不能再映射：`tenant_id`、`is_deleted`、`occurred_at`、`aggregate_version`、`synced_time`。
- `ddl` 是建表脚本的 classpath 路径；默认 `schema-update=true` 时必填；关闭 `schema-update` 后可不提供。
- 表名默认取定义里的 `table`，可被 `data-sync.consumer.domains.{domain}.table` 覆盖（可带库名 `db.table`）。

## 3. 镜像表 DDL 模板

镜像表由 starter 按 `MirrorDefinition.ddl` 自动创建/补列，脚本要求每列、每个索引各占一行，名称用反引号，表名与 `MirrorDefinition` 的默认 `table` 一致：

```sql
CREATE TABLE IF NOT EXISTS `mirror_example_product` (
  `product_id` bigint NOT NULL COMMENT '商品ID',
  `tenant_id` bigint NOT NULL COMMENT '租户ID',
  `product_name` varchar(64) DEFAULT NULL COMMENT '商品名称',
  `price` decimal(10,2) DEFAULT NULL COMMENT '售价',
  `counter` int DEFAULT NULL COMMENT '计数',
  `changed_at` datetime(3) DEFAULT NULL COMMENT '业务修改时间',
  `is_deleted` tinyint(1) NOT NULL DEFAULT 0 COMMENT '逻辑删除',
  `occurred_at` datetime(3) DEFAULT NULL COMMENT '事件时间',
  `aggregate_version` bigint DEFAULT NULL COMMENT '聚合版本',
  `synced_time` datetime(3) DEFAULT NULL COMMENT '同步时间',
  `created_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
  `updated_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',
  PRIMARY KEY (`product_id`),
  KEY `idx_tenant` (`tenant_id`, `is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='商品镜像表';
```

必备列与约束：

| 列 | 说明 |
|---|---|
| 主键列（如 `product_id`） | `MirrorDefinition.key` 指定的列，主键值取消息 `aggregateId` |
| `tenant_id` | 消息 `tenantId`，写入时自动填充 |
| 业务列 | 必须允许 NULL（删除消息可能先插入只含主键与删除标记的行），类型与快照字段对应 |
| `is_deleted` | 由消息 `op=DELETE` 或快照删除标记决定，删除只置 1 不物理删除 |
| `occurred_at` | 事件时间，取信封 `occurredAt` |
| `aggregate_version` | 版本条件列，幂等写入依赖它 |
| `synced_time` | 本地写入时间 `NOW(3)`，启动/消费端指标使用 |
| 时间列 | 模板示例包含 `created_time/updated_time`，由库默认值填充。创建人、更新人若要镜像，作为业务列自行声明并由快照同步 |

## 4. 配置

```yaml
spring:
  application:
    name: example-consumer
  datasource:
    url: jdbc:mysql://127.0.0.1:3306/example_consumer?useSSL=false
    username: root
    password: ${DB_PASSWORD}

data-sync:
  consumer:
    bootstrap-servers: 127.0.0.1:9092
    # batch-size: 500
    # retry-backoff-max: 30s
    # alert-after-failures: 5
    # health-enabled: false
    # kafka-properties:
    #   security.protocol: SASL_SSL
    domains:
      example-product:
        enabled: true
        # topic: bus.v1.example-product       # 默认按域名与模式推导
        # group-id: example-consumer.example-product  # 默认 {spring.application.name}.{domain}
        # writer: jdbc                        # 默认写镜像表；custom 不写镜像表，改调 ChangeHandler
        # table: mirror_example_product       # 覆盖 MirrorDefinition 的默认表名
        # data-source: primary                # 指定数据源 Bean 名，默认主数据源
        # schema-update: true                 # 默认 true
        # rebuild: false
        # payload-mode: PAYLOAD               # 默认即可；生产端 ID 模式投递的也是完整快照
```

说明：

- 消费端自动配置只要引入依赖即装载，但只有 `domains.{domain}.enabled=true` 的域才启动消费线程；未开启任何域时 `DataSyncConsumers` 仍可注入（状态为未追平）。
- `bootstrap-servers` 必填；`group-id` 与 `topic` 有默认值，但**不同服务不得共用同一个消费组**。
- 域名含下划线时，YAML 键需写成 `"[a_b]"`。
- 消费组会自动创建/订阅；topic 尚未创建时消费者会等待并周期性打印「topic 尚未就绪，等待创建」，不算消费失败。
- 多个实例首次启动且 `schema-update=true` 时可能同时执行补列/加索引 DDL，建议先启动一个实例完成建表，再扩容。
- `kafka-properties` 可传原生 Kafka Consumer 配置；`enable.auto.commit=false`、`auto.offset.reset=earliest`、反序列化器与 `max.poll.records` 由 starter 固定，不接受覆盖。

## 5. 建表与 schema-update

- 默认 `schema-update=true`：启动时按 `MirrorDefinition.ddl` 检查表；表不存在则 `CREATE TABLE`；表已存在则补齐缺失的列与索引（`ALTER TABLE ... ADD COLUMN / ADD KEY`）。**不删表、不删列、不改已有列**。需要建表权限与默认库（JDBC URL 指定库名）。
- 设置为 `false`：自行执行镜像表脚本，此时 `MirrorDefinition.ddl` 可不配置。
- 脚本解析要求：`CREATE TABLE` 中每列、每个索引各占一行，列名/索引名用反引号包裹，否则无法识别缺失项。
- 注意：`schema-update=true` 下如果字段类型发生不兼容变更，不会自动修改已有列，需要手工迁移（可先改脚本，再按需手工 `ALTER`）。

## 6. 读写镜像表与追平判断

业务代码直接查镜像表；需要判断数据是否完整时注入 `DataSyncConsumers`：

```java
@Service
public class MirrorService {
    private final DataSyncConsumers consumers;

    public List<ProductMirrorVO> listProducts() {
        SyncStatus status = consumers.status(ExampleProduct.PRODUCT);
        if (!status.isCaughtUp()) {
            throw new IllegalStateException("镜像数据仍在追平，暂不可查询全集");
        }
        return mapper.listProducts();
    }
}
```

`SyncStatus` 字段：

- `isCaughtUp()`：下游镜像表是否已完整。**首次接入（消费组无已提交位点）或 `rebuild=true` 时从「未追平」开始**，消费到启动时记录的末尾位点后变为已追平，之后不再变回；正常重启时消费组已有位点，直接视为已追平并开放查询。
- `getLag()`：本实例所分配分区未消费条数之和，未知为 `-1`。
- `getConsecutiveFailures()`：连续写入失败次数。
- `getLastError()`：最近一次失败原因摘要。

行为补充：

- 「追平」是本仓库的业务特定设计，非业界标准（项目决策 D-08）；`DataSyncConsumers.status(domain)` 对未开启的域返回新实例（`caughtUp=false`）。
- 重建镜像表流程：清空/重建镜像表后，把该域配置 `rebuild: true` 启动。starter 会把消费组位点重置到最早并从头消费，追平后 `caughtUp=true`；随后将 `rebuild` 改回 `false`（否则每次启动都会重放）。重建期间不要对未追平表提供全集查询。
- `DataSyncConsumers` 还提供 `statuses()`、`start(domain)`、`stop(domain)`，支持按域启停（实现 `SmartLifecycle`，容器启动时自动启动）。
- 健康检查：配置 `data-sync.consumer.health-enabled=true` 后注册名为 `dataSync` 的 `CompositeHealthContributor`，追平前为 `DOWN`，追平后为 `UP`（之后写入失败仍保持 `UP`）。不要放进存活检查；就绪检查也挡不住经注册中心的调用，需要拦截的入口请在代码里判断 `SyncStatus.isCaughtUp()`。

## 7. 写入幂等与失败处理

- **单线程整批处理**：每个域一个消费线程，`poll` 一批后整批解析并写入；解析失败（如字段缺失、模式不匹配、域不一致）视为整批失败进入重试路径。
- **同批折叠**：同一批内同一聚合保留 `aggregate_version` 最大的一条；若该条是 `DELETE`，再带上同批最后一条非删除快照：先落快照行，再置删除，避免出现只剩删除标记的空行。
- **版本条件写入**：
  - 更新 SQL 只在 `VALUES(aggregate_version) >= COALESCE(aggregate_version, 0)` 时覆盖业务列、`is_deleted`、`occurred_at`；`aggregate_version` 最后更新（MySQL 从左到右赋值语义）。
  - 删除 SQL 只置 `is_deleted=1`（并更新 `occurred_at`、`aggregate_version`、`synced_time`），不物理删除、不清空业务列；同条件保证旧消息重放不会覆盖新数据。
  - 重复投递、旧消息重放、位点提交失败后的重投都由版本条件跳过，接入方不需要 inbox 去重表。
- **位点提交**：写库事务成功后 `commitSync`；提交失败只告警，重投由版本条件跳过。分区收回时把已写库位点提交一次。
- **失败退避**：写入失败停在本批、`seek` 回首条、按指数退避（1s 起，上限 `retry-backoff-max`，默认 30s）重试，不提交位点；连续失败达到 `alert-after-failures` 输出「数据同步 {domain}告警」错误日志。**某次失败算出的等待达到上限后**改为逐条解析与写入，仍失败的记录记错误日志并跳过，同批其余消息照常写入后再提交位点。消费端不落死信表、不提供人工重放；需要补数据时由生产端发起全量重发。
- **提交失败 / 线程异常**：消费线程意外异常会记录告警并按退避重建消费者；切换/重新分配位点按 Kafka 语义处理。

## 8. 自定义处理（不写镜像表）

默认 `writer=jdbc`：starter 按 `MirrorDefinition` 写镜像表，现有接入方式不变。

某域只想拿到变更后自行判断、回调或做其他处理、不落镜像表时：

1. 配置 `data-sync.consumer.domains.{domain}.writer=custom`。
2. 注册该域的 `ChangeHandler<P>` Bean。未注册时启动失败。

```java
@Bean
ChangeHandler<ExampleProduct> exampleProductHandler() {
    return new ChangeHandler<>() {
        @Override
        public DomainKey<ExampleProduct> domain() {
            return ExampleProduct.PRODUCT;
        }

        @Override
        public int deleted(ExampleProduct payload) {
            return payload == null || payload.getIsDeleted() == null ? 0 : payload.getIsDeleted();
        }

        @Override
        public void handle(List<Change<ExampleProduct>> changes) {
            for (Change<ExampleProduct> change : changes) {
                // 自行判断或回调。失败抛异常，starter 按写入失败同样退避重试。
            }
        }
    };
}
```

```yaml
data-sync:
  consumer:
    bootstrap-servers: 127.0.0.1:9092
    domains:
      example-product:
        enabled: true
        writer: custom
```

约定：

- `writer=custom` 时不写镜像表、不执行该域 `schema-update`，也不要求 `DataSource` 或 `MirrorDefinition`。若仍注册了该域 `MirrorDefinition`，只用它的快照类型与删除标记解析消息。
- 未配 `MirrorDefinition` 时，用 `ChangeHandler.domain()` 确定快照类型，删除标记取 `ChangeHandler.deleted`（默认 0）。需要正确识别快照里的逻辑删除时请覆盖 `deleted`。
- `handle` 在消费线程上同步执行。失败必须抛出，由 starter 按现有退避重试；不要吞异常或丢进异步线程后返回。
- 位点提交失败或重平衡后同一批可能再次送达，处理必须幂等。消费线程没有登录上下文，租户用 `change.getTenantId()`。
- `writer=jdbc` 时若也注册了该域 `ChangeHandler`，镜像写入成功后再调用 `handle`，便于落库后判断或回调。处理失败会重试整批，镜像写入靠版本条件保持幂等。
- `ConsumeLogCallback` 仍是处理成功后的日志回调，异常会被忽略。业务判断与可失败回调请用 `ChangeHandler`。

## 9. 消息日志回调

默认实现 `DefaultConsumeLogCallback` 每批处理完成后打印本批条数与消息 ID。单条消息的业务标识只在 debug 输出，不打印 payload 原文。需要自定义日志格式或增强内容时，注册自己的 `ConsumeLogCallback` Bean 覆盖默认实现：

```java
@Bean
ConsumeLogCallback myConsumeLogCallback() {
    return new ConsumeLogCallback() {
        @Override
        public void onReceived(ConsumedMessage message) {
            Change<?> change = message.change();
            log.info("sync domain={} key={} id={} version={} op={} source={}",
                    message.domain(), message.key(), change.getId(),
                    change.getAggregateVersion(), change.getOp(), change.getSource());
        }

        @Override
        public void onBatch(ConsumedBatch batch) {
            log.info("sync domain={} topic={} 本批 {} 条 ids={}",
                    batch.domain(), batch.topic(), batch.count(), batch.ids());
        }
    };
}
```

回调约定：

- `onReceived(ConsumedMessage)`：消息解析并处理成功后逐条调用；失败重试不会重复回调，被跳过的消息不回调。
- `onBatch(ConsumedBatch)`：`ConsumeLogCallback` 的默认方法，每批处理完成后调用一次；提供 `domain`、`topic`、`count`（本批消息条数，含因无法解析或处理失败被跳过的消息）、`ids`（本批已处理消息的聚合主键列表）。
- 回调在消费线程上执行，多域开启时同一 Bean 会被多个消费线程并发调用，实现必须线程安全且不得阻塞。
- 位点提交失败或重平衡重投时同一条消息可能再次回调，实现需能容忍重复。
- 回调抛出的异常会被忽略并汇总成一条警告日志，不影响处理与位点提交。业务判断请用 `ChangeHandler`。
- `ConsumedMessage` 只携带消息元数据与解析后的 `Change`，不携带原始 JSON；自定义日志不得把 payload 中的 L3/L4 敏感字段原文写进日志。

## 10. ID 模式（按域可选）

默认 PAYLOAD 模式下，事务内完整快照进 outbox 与 Kafka，消费端直接写镜像表。按域可切换为 ID 模式：事务内只登记主键，提交后由生产端 starter 回调该域 `DataDomain.loadSnapshot`，再把完整快照投到 Kafka。两种模式消费端收到的都是完整业务行，消费端保持默认 PAYLOAD。

- 生产端：`bus.payload-mode: ID` 或 `bus.domain-payload-modes.<domain>: ID`。实时发布与回填在事务内都不读取完整快照；outbox 的 `payload_json` 为 `{}`。relay 领取后按主键批量回查，`DELETE` 不回查。回查失败或缺行不会投递空消息。
- 消费端：不必改 `payload-mode`，也不必实现 `SnapshotLoader`。详情域与商品域一样，用消息里的完整快照写镜像表。

## 11. 消费端配置项

前缀 `data-sync.consumer`。

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `data-sync.consumer.bootstrap-servers` | - | Kafka 地址，必填 |
| `data-sync.consumer.kafka-properties` | 空 | 追加 Kafka Consumer 原生配置（安全认证等） |
| `data-sync.consumer.batch-size` | `500` | 单批拉取条数，1~1000 |
| `data-sync.consumer.retry-backoff-max` | `30s` | 失败退避上限，不得小于 1 秒 |
| `data-sync.consumer.alert-after-failures` | `5` | 连续失败告警阈值 |
| `data-sync.consumer.health-enabled` | `false` | 是否注册名为 `dataSync` 的健康检查项 |
| `data-sync.consumer.domains.{domain}.enabled` | `false` | 是否开启该域消费 |
| `data-sync.consumer.domains.{domain}.topic` | `bus.v1.{domain}` | 订阅 topic；长度 ≤ 128 |
| `data-sync.consumer.domains.{domain}.group-id` | `{spring.application.name}.{domain}` | 消费组；长度 ≤ 128，不同服务不得共用 |
| `data-sync.consumer.domains.{domain}.writer` | `jdbc` | `jdbc` 写镜像表；`custom` 不写镜像表，改调该域 `ChangeHandler` |
| `data-sync.consumer.domains.{domain}.table` | 定义里的 `table` | 覆盖镜像表名，可带库名。仅 `writer=jdbc` 生效 |
| `data-sync.consumer.domains.{domain}.data-source` | 主数据源 | 指定数据源 Bean 名。仅 `writer=jdbc` 生效 |
| `data-sync.consumer.domains.{domain}.schema-update` | `true` | 启动建表/补缺列缺索引。仅 `writer=jdbc` 生效 |
| `data-sync.consumer.domains.{domain}.rebuild` | `false` | 重建镜像表后置 true，追平后改回 |
| `data-sync.consumer.domains.{domain}.payload-mode` | `PAYLOAD` | 默认即可。生产端 ID 模式投递的也是完整快照 |

启动阶段校验：`bootstrap-servers` 非空、`group-id`/`topic` 非空且 ≤ 128、`batch-size` 在 1~1000、`retry-backoff-max >= 1s`；`writer` 只能是 `jdbc` 或 `custom`；`writer=jdbc`（默认）时开启的域必须有 `MirrorDefinition`；`writer=custom` 时必须有该域 `ChangeHandler`；多个同域 `MirrorDefinition` 或 `ChangeHandler` 重复注册会在启动失败。

## 12. 消费端可观测

- 指标前缀 `data-sync.consumer.{domain}`（需要 `MeterRegistry`）：
  - `.lag`：本实例分区未消费条数之和（未知 -1）
  - `.consecutive_failures`：连续写入失败次数
  - `.caught_up`：是否已追平（1/0）
  - `.e2e_latency`：outbox 写入到下游表写入成功的时延（p50/p95/p99）
  - `.messages{source=CHANGE|REPUBLISH}`：写入成功消息计数
- 健康检查项：`data-sync.consumer.health-enabled=true` 时注册 `dataSync`，详情包含 `lag`、`consecutiveFailures`、`lastError`。
- 失败日志关键字：「数据同步 {domain}告警」（连续失败/跳过消息/消费线程异常）、「数据同步 {domain} →」（正常推进信息）。

## 13. 消费端扩展点

### 13.1 扩展点总览

| 扩展点 | 方式 | 是否可替换默认实现 | 说明 |
|---|---|---|---|
| 镜像表结构/列映射 | `MirrorDefinition` Builder | `writer=jdbc`（默认）时每个消费域一个 | 表名、主键、业务列、删除标记、DDL；总线保留列不可映射 |
| 自定义处理 | 该域 `writer=custom` + `ChangeHandler` Bean | `writer=custom` 时必须提供 | 不写镜像表，由接入方判断、回调或其他处理；失败抛异常触发重试 |
| 消费域 | 注册多个 `MirrorDefinition` 或 `ChangeHandler` Bean + `domains.{domain}` | 配置 | 每个域独立消费线程、状态、指标 |
| 表名覆盖 | `domains.{domain}.table` | 配置 | 不改代码即可映射到不同镜像表，可带库名 |
| 数据源 | `domains.{domain}.data-source` 或提供 `DataSource` Bean | 配置 | 多库场景按域指定数据源 |
| 消息日志 | 自定义 `ConsumeLogCallback` Bean | 是（`@ConditionalOnMissingBean`） | 替换默认日志实现；必须线程安全、不阻塞、容忍重复 |
| 健康检查项 | 自定义名为 `dataSync` 的 `CompositeHealthContributor` Bean | 是（`@ConditionalOnMissingBean(name="dataSync")`） | 替换默认健康聚合 |
| 消费总入口 | 自定义 `DataSyncConsumers` Bean | 是（`@ConditionalOnMissingBean`） | 高级场景整体替换域内消费者装配，需自行维持接口语义 |
| 指标 | 提供 `MeterRegistry` Bean | 可选 | 自动注册消费端指标 |
| Kafka 原生配置 | `data-sync.consumer.kafka-properties` | 配置 | 认证/SSL/拦截器等；提交方式、起始位点、反序列化器与 `max.poll.records` 固定 |

### 13.2 场景一：镜像表新增列或索引

1. 在 `MirrorDefinition` 中追加 `.column("new_col", ExampleProduct::getNewField)`。
2. 在 `MirrorDefinition.ddl` 指向的脚本里同位置追加一行列定义（或索引定义）。
3. 以 `schema-update=true`（默认）重启：表已存在时 starter 自动 `ALTER TABLE ... ADD COLUMN` / `ADD KEY` 补齐缺失项，不删列不改类型。
4. 存量行的新列值为 NULL，需要历史数据补全时，由生产端发起全量重发（`op=SNAPSHOT`）重新下发当前整行。

注意：不要映射总线保留列（`tenant_id`、`is_deleted`、`occurred_at`、`aggregate_version`、`synced_time`）与主键列，否则 `MirrorDefinition.build()` 直接失败；新列必须允许 NULL。

### 13.3 场景二：多域、多数据源、表名覆盖

多个域只需注册多个 `MirrorDefinition` Bean，并在配置里逐个开启：

```yaml
data-sync:
  consumer:
    bootstrap-servers: 127.0.0.1:9092
    domains:
      product:
        enabled: true
        table: db_product.mirror_product     # 覆盖定义默认表名，可带库名
        data-source: productDataSource       # 指定数据源 Bean 名
      category:
        enabled: true
        data-source: categoryDataSource
```

```java
@Configuration
public class ConsumerDataSources {
    @Bean DataSource productDataSource(...) { ... }
    @Bean DataSource categoryDataSource(...) { ... }
}
```

starter 会按域使用的 `JdbcTemplate` 对应的数据源自动创建独立 `DataSourceTransactionManager`，无需手工声明事务管理器；不同域消费线程互不阻塞，状态与指标按域隔离。覆盖表名时 `MirrorDefinition.ddl` 脚本里仍写默认表名，starter 用脚本中的表定义创建/补列到覆盖后的表。

### 13.4 场景三：替换默认消息日志

默认回调在每批结束后打印条数与消息 ID，单条明细只在 debug 输出。需要接入审计、链路或自定义格式时注册自己的 `ConsumeLogCallback` Bean（完整示例见第 8 节），注意：

- 只实现 `onReceived` 即可，`onBatch` 是接口默认方法；需要批次日志时再覆盖。
- 回调在消费线程执行且多域共享同一个 Bean，必须线程安全、不能阻塞；同一条消息可能因重投再次回调。
- 只打印业务标识，禁止输出 payload 中的 L3/L4 敏感字段；回调异常会被捕获，不影响写入与位点提交。

### 13.5 场景四：不写镜像表，只做自定义处理

见第 8 节。该域配置 `writer=custom` 并注册 `ChangeHandler` 后，starter 仍负责订阅、解析、退避重试、位点提交与追平，但不写镜像表。

### 13.6 场景五：自定义健康检查与完整接管消费装配

- 替换健康检查项：注册名为 `dataSync` 的 `CompositeHealthContributor` Bean；默认健康检查项只在 `data-sync.consumer.health-enabled=true` 时创建且带 `@ConditionalOnMissingBean(name="dataSync")`，自定义同名 Bean 会覆盖默认实现（装配条件以 `DataSyncConsumerAutoConfiguration` 为准）。
- 完整接管：`DataSyncConsumers` Bean 带 `@ConditionalOnMissingBean`，高级场景可提供自己的实例。注意 `DataSyncConsumersFactory` 是包内实现（非公开扩展点），自行实现时必须保持 `status(domain)`/`statuses()` 语义、实现 `SmartLifecycle` 启停，并自行承担消费循环、状态与指标注册；一般接入无需走到这一步。

### 13.7 消费端不可扩展的边界

- 默认写入器仍是通用 JDBC 写入器（`JdbcChangeWriter`）。跳过镜像写入或在落库后追加处理，使用公开的 `ChangeHandler`，不要依赖内部 `ChangeWriter`。自行写镜像表时不要绕过版本条件。
- 没有消费端死信表或人工重放 SPI；需要补数据时由生产端走全量重发。
- `batch-size`、`retry-backoff-max`、`alert-after-failures` 只有全局配置，不能按域单独覆盖；`poll-timeout` 当前未对外暴露配置。
- 消费组自动提交、起始位点（`earliest`）、String 反序列化器与 `max.poll.records` 由 starter 固定，不能通过 `kafka-properties` 覆盖。
- 线协议编解码由 `EnvelopeCodec` 固定，不能替换为业务 `ObjectMapper`；需要新字段时按线协议兼容规则追加字段。

---

# 线协议（data-sync-common）

生产端与消费端共享的唯一稳定契约是 `MessageEnvelope<P>`，由 `EnvelopeCodec` 使用独立的 Jackson 配置编解码（不依赖业务应用的 `ObjectMapper`，避免 Long→String、日期格式等应用侧配置污染线协议）。

## 信封字段（v2）

| 字段 | 类型 | 说明 |
|---|---|---|
| `eventId` | String | 事件稳定身份，取事务内生成的 outbox 主键；重发与死信重放保持不变 |
| `domain` | String | 数据域，与 `DomainKey.name`、`bus.domain`、topic 推导一致 |
| `schemaVersion` | Integer | 固定为 2。PAYLOAD 与 ID 模式投递到 Kafka 的信封相同 |
| `tenantId` | Long | 租户 ID |
| `aggregateId` | String | 聚合主键字符串，同时作为 Kafka 消息 key |
| `aggregateVersion` | long | 该聚合的事务内递增版本；同聚合有序与消费端乱序检测 |
| `op` | `Operation` | `CREATE` / `UPDATE` / `DELETE` / `SNAPSHOT` |
| `source` | `ChangeSource` | `CHANGE`（业务变更）/ `REPUBLISH`（全量回填） |
| `occurredAt` | `OffsetDateTime` | 事件写入时间，近似业务事务提交时间 |
| `traceId` | String | 从业务线程 MDC 捕获，relay 不重新取值 |
| `producer` | String | 生产者服务名 |
| `payload` | P | 完整业务快照。PAYLOAD 在事务内读取；ID 在提交后由生产端回查。`DELETE` 为空对象 |

编码约定：枚举线协议值使用大写名称；日期输出为 ISO-8601 字符串（`WRITE_DATES_AS_TIMESTAMPS` 关闭）；反序列化忽略未知字段，使 v2 消费者能读取在途 v1 消息里的 `seq`/`rowHash` 旧字段（存在但忽略，按存量消息消费完处理）。

## 兼容性约束

- `common` 里的 v2 信封字段名与 JSON 格式固定；**新增字段只能追加**，不兼容变更需升版并人工确认。
- 变更新增数据域时，生产端与消费端需同时确认 `DomainKey` 名称、快照类型与 topic 一致。
- 升级线协议版本时，先升级消费端（兼容旧版本消息）再升级生产端。

## 重发 DTO

`com.datasync.common.republish` 下提供 `RepublishRequest`、`RepublishQuery`、`RepublishBatchView`，仅为 DTO；HTTP 路径、鉴权与租户归属校验由接入业务服务负责。

---

# 部署与运维建议

## Kafka

- Topic 命名：`bus.v1.{domain}`。
- 建议 topic 配置：`cleanup.policy=compact`、`segment.ms=1d`、`min.compaction.lag.ms=1d`（同聚合以 `aggregateId` 为 key，压缩保留最新快照语义；是否压缩按消费方重放策略评估）。
- 生产端 Kafka 固定开启幂等与 `acks=all`；`delivery.timeout.ms` 调整时须同步增大 `bus.publisher.lease-ms`，否则启动校验失败。
- 生产端开启 `bus.republish.enabled` 时，回填只产生增量事件，不会重建 topic。

## Redis（仅生产端）

| 键/频道 | 用途 |
|---|---|
| `bus:outbox:{domain}` | 事务提交后唤醒 relay 的广播频道 |
| `bus:relay:{domain}:{shard}` | 分片归属锁（Redisson 看门狗续期） |
| `bus:republish:{domain}` / `:create` | 回填执行锁 / 定期建批锁 |
| `bus:cleanup:{domain}` | 清理锁 |

所有键都以 `domain` 分段；多实例部署时同一域的 relay 由分片锁天然互斥，不需要额外选主。Redis 不可用会影响开启 relay 的启动（自动创建客户端时启动探测失败直接报错）与生产端运行。

## 多实例与重发

- 生产端多实例：建议每实例配置唯一 `bus.publisher.worker-id`（0~2047），避免同一毫秒序列冲突；`shard-count` 对同域所有实例保持一致，否则同一聚合可能落到不同分片，破坏顺序假设。
- 消费端多实例：同一消费组内 Kafka 按分区分配，starter 每个域单线程消费本实例分配到的分区；不同服务不得共用消费组。

## 清理与保留

- outbox 终态即逻辑删（`is_deleted=1`），默认保留 7 天；已处理死信默认 30 天；`DONE` 批次默认 180 天。
- 物理清理当前未实现（`physical-purge-enabled` 仅声明），不要误以为开启后会删除历史数据。

## 告警

- 生产端：日志含「总线告警」的 ERROR 日志（积压 lag、死信、重试次数偏高、relay 异常、租约丢失、清理/建批失败等）。
- 消费端：日志含「数据同步 {domain}告警」的 ERROR 日志（连续失败、跳过无法写入的消息、消费线程异常）。
- 建议接入日志关键字告警，并配合 Micrometer 指标（`bus.outbox.lag.seconds`、`bus.outbox.dead`、`data-sync.consumer.{domain}.lag`、`.consecutive_failures`、`.caught_up`）。

---

# 构建与测试

```bash
# 全量构建与测试（父 POM 使用 Spring Boot 父级，Java 21）
mvn clean install

# 只构建某个模块及其依赖
mvn -pl data-sync-producer-spring-boot-starter -am clean test
mvn -pl data-sync-consumer-spring-boot-starter -am clean test

# 运行示例
mvn -pl data-sync-example/producer -am spring-boot:run
mvn -pl data-sync-example/consumer -am spring-boot:run
```

单元测试使用 JUnit 5 + Mockito + AssertJ；部分测试（如 `JdbcChangeWriterTest`、`ProducerSchemaInitializerMysqlTest`）依赖本机 MySQL（`LocalMysql` 测试辅助类），运行前请确认测试环境数据库可用或按测试说明跳过。

发布到私有仓库前请确认 `pom.xml` 中的 `groupId`（`io.github.yuan686`）、版本（`1.0.1`）与仓库地址符合发布规范；本项目不依赖任何外部工程坐标（父 POM 为 Spring Boot 官方 parent，发号器与异常内置）。

---

# 示例模块

`data-sync-example` 包含两个可独立运行的 Spring Boot 业务服务示例，不在发布范围内：

- `producer`（端口 9992）：同一进程投递两个域。商品走 PAYLOAD，事务内写完整快照；商品详情走 ID，事务内只登记主键，提交后由 starter 回查完整快照再投递。另提供手动重发与查询进度接口。数据同步接入代码在 `producer/.../bus/`。
- `consumer`（端口 9991）：两个域都直接用消息中的完整快照写镜像。查询接口返回的都是完整业务数据。数据同步接入代码在 `consumer/.../bus/`，镜像表 DDL 在 `consumer/src/main/resources/bus/`。

示例只连本机 MySQL、Redis、Kafka，不依赖任何外部业务工程，不在启动时造演示数据。示例 `application.yml` 中数据源默认 `root/123456`，请按本机环境调整。

## 准备与启动

```bash
# 1. 安装 starter
mvn clean install

# 2. 生产端示例：总线表由 bus.schema-update=true 自动创建，另执行商品表与详情表脚本
mysql -uroot -p123456 example_producer < data-sync-example/producer/src/main/resources/ddl/example_product.sql
mysql -uroot -p123456 example_producer < data-sync-example/producer/src/main/resources/ddl/example_product_detail.sql

# 3. 先启动消费者（9991），再启动生产者（9992）
mvn -pl data-sync-example/consumer -am spring-boot:run
mvn -pl data-sync-example/producer -am spring-boot:run
```

消费端示例关闭了手动建表需求：镜像表默认由 starter 按 `schema-update=true` 自动建表补列；若关闭 `schema-update`，自行执行 `data-sync-example/consumer/src/main/resources/bus/` 下对应脚本。

## 接口与联调场景

两端响应统一为 `{success, code, message, data, traceId}`，`traceId` 同时写入响应头与日志。

生产端接口：

| 方法与路径 | 说明 |
|---|---|
| `POST /api/v1/products` | 新增商品（CREATE），同事务写业务表并发布 |
| `PUT /api/v1/products/{id}` | 修改商品（UPDATE），校验路径主键与请求主键一致及租户归属 |
| `DELETE /api/v1/products/{id}?tenantId=` | 逻辑删除并发布 DELETE |
| `GET /api/v1/products/{id}?tenantId=` | 查询单个商品 |
| `GET /api/v1/products?tenantId=&pageNo=&pageSize=` | 分页查询商品（pageSize 上限 200） |
| `POST /api/v1/product-details` | 新增商品详情（CREATE），ID 模式同事务只登记主键 |
| `PUT /api/v1/product-details/{id}` | 修改商品详情（UPDATE） |
| `DELETE /api/v1/product-details/{id}?tenantId=` | 逻辑删除详情并发布 DELETE |
| `GET /api/v1/product-details/{id}?tenantId=` | 查询单个详情 |
| `GET /api/v1/product-details?tenantId=&pageNo=&pageSize=` | 分页查询详情（pageSize 上限 200） |
| `POST /api/v1/republish` | 按租户手动建重发批次。`domains` 可一次传入多个域；只传 `domain` 时重发该域；都不传时重发全部已配置域。响应 `data` 为批次列表 |
| `GET /api/v1/republish/{batchId}?tenantId=&domain=` | 查询重发批次进度；省略 `domain` 时在已配置域中查找该批次 |

消费端接口：

| 方法与路径 | 说明 |
|---|---|
| `GET /api/v1/products` | 查询镜像表中的所有商品 |
| `GET /api/v1/product-details` | 查询镜像表中的所有商品详情 |

联调预期：

| 场景 | 接口 | 预期 |
|---|---|---|
| 新增商品 | `POST /api/v1/products` | PAYLOAD：业务表与完整快照同事务写入，relay 投递后消费端镜像表出现该商品 |
| 修改商品 | `PUT /api/v1/products/{id}` | `aggregate_version` 递增，镜像表更新为新快照 |
| 逻辑删除 | `DELETE /api/v1/products/{id}?tenantId=1` | 业务表 `is_deleted=1`，镜像表按版本置删除标记且保留名称 |
| 新增详情 | `POST /api/v1/product-details` | ID：outbox 只保存主键；relay 回查完整快照后投递，消费端镜像表出现完整详情 |
| 事务回滚 | 以已存在主键再次 `POST /api/v1/products`（409） | 业务表与 `bus_outbox` 同事务回滚，不产生 Kafka 消息 |
| 手动重发 | `POST /api/v1/republish`、`GET /api/v1/republish/{batchId}` | 可一次为多个域建批，并按 `bus.republish.*` 速率/窗口回填 |
| 查询镜像 | `GET /api/v1/products`、`GET /api/v1/product-details` | 返回镜像表中的完整商品或详情 |

示例快速调用：

```bash
# 新增 1001
curl -X POST http://127.0.0.1:9992/api/v1/products -H 'Content-Type: application/json' \
  -d '{"id":1001,"tenantId":1,"name":"无线鼠标","price":89.00,"counter":0}'

# 修改 1001
curl -X PUT http://127.0.0.1:9992/api/v1/products/1001 -H 'Content-Type: application/json' \
  -d '{"id":1001,"tenantId":1,"name":"无线鼠标静音版","price":99.00,"counter":1}'

# 逻辑删除 1001
curl -X DELETE 'http://127.0.0.1:9992/api/v1/products/1001?tenantId=1'

# 新增详情 2001（ID 投递）
curl -X POST http://127.0.0.1:9992/api/v1/product-details -H 'Content-Type: application/json' \
  -d '{"id":2001,"tenantId":1,"productId":1001,"title":"无线鼠标详情","content":"静音微动，续航 12 个月。"}'

# 手动重发该租户的全部已配置域
curl -X POST http://127.0.0.1:9992/api/v1/republish -H 'Content-Type: application/json' -d '{"tenantId":1}'

# 只重发指定域
curl -X POST http://127.0.0.1:9992/api/v1/republish -H 'Content-Type: application/json' \
  -d '{"tenantId":1,"domains":["example-product","example-product-detail"]}'

# 查询镜像表
curl 'http://127.0.0.1:9991/api/v1/products'
curl 'http://127.0.0.1:9991/api/v1/product-details'
```

示例接口的 `tenantId` 由请求传入，仅用于本机联调；真实业务服务应从登录上下文获取并校验数据归属。

验证 SQL：

```sql
-- 生产端：已投递事件。两种模式的 Kafka 消息都是完整快照；详情域 outbox 在投递前 payload_json 为 {}
SELECT domain, aggregate_id, aggregate_version, op, schema_version, payload_json, status, is_deleted
FROM example_producer.bus_outbox ORDER BY id;

-- 生产端：手动重发批次
SELECT id, domain, trigger_type, status, total_count, written_count FROM example_producer.bus_republish_batch;

-- 消费端：镜像表。两种模式最终都是完整业务列
SELECT product_id, product_name, price, is_deleted, aggregate_version
FROM example_consumer.mirror_example_product ORDER BY product_id;

SELECT detail_id, product_id, title, content, is_deleted, aggregate_version
FROM example_consumer.mirror_example_product_detail ORDER BY detail_id;
```

更多示例细节见 `data-sync-example/README.md`、`data-sync-example/producer/README.md`、`data-sync-example/consumer/README.md`。仓库根目录的 `producer.http` / `consumer.http` 可在 IntelliJ HTTP Client 或 VS Code REST Client 中直接执行。

---

# 常见问题

**Q：启动报「开启 relay 必须提供 RedissonClient，或配置 spring.data.redis」**  
完整模式（`bus.enabled=true`）需要 Redis。配置 `spring.data.redis.host/port`（或 `url`），或自行提供 `RedissonClient` Bean；只写 outbox 模式改用 `bus.outbox.enabled=true` 且不配 `bus.enabled`。

**Q：启动报「bus.domain 与 bus.domains 不能同时配置」或「必须配置 bus.domain 或 bus.domains」**  
开启任一模式后必须二选一；多域用 `bus.domains`，单域用 `bus.domain`。

**Q：启动报 lease 与 delivery.timeout.ms 不匹配**  
`bus.publisher.lease-ms` 必须不小于 `delivery.timeout.ms + 5000`；改大 Kafka `delivery.timeout.ms` 时同步改大 `lease-ms`，并满足 `renew-interval-ms < renew-stale-ms < lease-ms` 与 `renew-interval-ms < lease-ms / 2`。

**Q：启动报「数据域 xxx 没有对应的 DataDomain」**  
完整模式下 `bus.domain(s)` 中每个域都必须有一个 `DataDomain` Bean（或 `TenantDataDomain` 子类），且 `domain()` 返回值与配置一致。

**Q：调用 `publish` 抛 `IllegalStateException: 写 outbox 必须处于真实事务内`**  
`ChangePublisher`/`ChangeRecorder` 必须在真实 Spring 事务内调用（例如 Service 写方法上的 `@Transactional(rollbackFor = Exception.class)`）；只读事务或事务外调用会被拒绝。

**Q：事务成功但 outbox 没数据 / 事件没发出**  
检查 `bus.enabled`/`bus.outbox.enabled` 是否开启、`bus.domain(s)` 是否包含该域、`ChangeRecorder.isEnabled()` 是否为 true；relay 侧检查 Redis 与 Kafka 是否可用、消费端是否已按正确 topic 订阅、`bus.publisher.scan-interval-ms` 兜底扫描是否生效。

**Q：生产者日志提示「仍有未完成投递」或积压告警**  
检查 Kafka 与 Redis 连通性、Broker 是否可写、topic 是否存在/授权是否正确、`bus.publisher.batch-size` 与 `rate-per-second` 是否满足吞吐；查看 `bus_outbox` 中 `status IN (0,5)` 行的 `last_error` 与 `attempts`。

**Q：消费端一直未追平**  
确认 `data-sync.consumer.domains.{domain}.enabled=true`、`bootstrap-servers`/`topic`/`group-id` 正确、生产端已发布且域名一致、消费端日志显示「开始追平」；首次接入或 `rebuild=true` 需要消费到启动时末尾位点才 `caughtUp=true`。topic 不存在时消费端只等待不失败。

**Q：消费端写入失败**  
先按指数退避停在本批重试；退避达到上限后逐条写入，仍失败的记录记「数据同步 {domain}告警」错误日志并跳过，同批其余消息照常提交位点。幂等由镜像表 `aggregate_version` 版本条件保证，接入方无需处理重复投递；需要补数据时由生产端发起全量重发。

**Q：日志里有「总线告警 域 xxx 未配置，变更不会记录」**  
`ChangePublisher`/`ChangeRecorder` 使用的域名不在 `bus.domain(s)` 中。修正配置或调用参数中的 `DomainKey` 名称。

**Q：ID 模式详情没有同步到消费端**  
确认生产端 `bus.domain-payload-modes.example-product-detail=ID`，消费端保持默认 PAYLOAD 且 topic 为 `bus.v1.example-product-detail`。生产端 relay 会回调详情域的 `loadSnapshot`；若回查缺行，该事件会重试，不会把空 payload 写到 Kafka。

**Q：多个实例首次启动同时补列失败**  
消费端 `schema-update=true` 多实例并发执行 DDL 可能冲突，建议先启动一个实例完成建表/补列再扩容，或关闭自动更新改为发布前集中执行脚本。

**Q：想改 Kafka topic 名称或镜像表名**  
生产端单域用 `bus.kafka.topic`（多域按 `bus.v1.{domain}` 推导，不提供逐域 topic 配置）；消费端用 `data-sync.consumer.domains.{domain}.topic` 与 `.table`。两端 topic 必须一致。消费端覆盖表名时 `MirrorDefinition.ddl` 脚本里仍写默认表名，starter 会用脚本中表定义创建覆盖后的表。

**Q：需要查看死信或重放**  
生产端注入 `DeadLetterService`，`listPending(domain, limit)` 查看待重放死信，`replay(deadLetterId)` 复位原 outbox 行并保留原 `event_id`。消费端没有死信表，需要补数据时在生产端发起全量重发。

**Q：为什么没有 HTTP 接口来建重发批次或查死信？**  
本仓库定位是 SDK/Starter（项目决策 D-12），不定义 HTTP 路径；`RepublishService`、`DeadLetterService`、`RepublishRequest/Query/View` 均为库 API/DTO，由接入业务服务按自身鉴权与租户归属规则暴露接口。

## 设计约束与已知边界

- **投递语义**：at-least-once + 消费端幂等 = effectively-once；不声称端到端 exactly-once。
- **有序性**：同聚合有序由 Kafka key + `aggregate_version` 保证；不追求跨聚合全局顺序。
- **无外部工程依赖**：`groupId=io.github.yuan686`，父 POM 为 Spring Boot 官方 parent，发号器与异常内置。
- **D-08**：追平判断（`caughtUp`/`rebuild`）为本仓库业务特定设计，非业界标准。
- **D-12**：SDK 不定义 HTTP 路径，重发/死信接口由业务服务暴露。
- **物理清理**：`bus.cleanup.physical-purge-enabled` 当前仅声明未实现，需单独授权的运维动作。
- **消费端不落死信、不提供人工重放**：补数据走生产端全量重发。
- **消费端默认写镜像表**：`writer=jdbc` 使用 `JdbcChangeWriter`。不落库的自定义处理把该域配成 `writer=custom` 并注册 `ChangeHandler`。
