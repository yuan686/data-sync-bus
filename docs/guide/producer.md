# 生产端 Starter

`data-sync-producer-spring-boot-starter` 负责「业务事务内记录变更 → 可靠投递 Kafka」，并附带全量回填、死信重放与逻辑清理。数据同步与消息通知在生产端没有区别：都是把业务变更写入 outbox 并投递。

本页覆盖：快速接入、数据域定义、事务内发布 API、数据表、运行机制要点、完整配置参考、扩展点与边界。系统视角见[架构概览](/guide/architecture)；底层设计动机与故障恢复请读 [Outbox 与版本](/guide/outbox)、[Relay 投递机制](/guide/relay) 与[全量回填](/guide/backfill)。

## 1. 引入依赖

```xml
<dependency>
    <groupId>io.github.yuan686</groupId>
    <artifactId>data-sync-producer-spring-boot-starter</artifactId>
    <version>1.0.6</version>
</dependency>
```

接入工程需要提供：

- 一个可写的业务 `DataSource`（业务表与总线 outbox 表必须在**同一个库、同一个 Spring 事务**中提交）；
- MyBatis 或 MyBatis-Plus（starter 已传递 `mybatis-plus-core`、`mybatis-plus-annotation`、`mybatis-spring`）；
- Spring 事务管理器（如 `spring-boot-starter-jdbc` 提供的 `DataSourceTransactionManager`）；
- 完整模式额外需要 Kafka 与 Redis/Redisson；只写 outbox 模式可以都不配置。

## 2. 两级开关与最小配置

| 模式 | 配置 | 装配内容 | 额外要求 |
|---|---|---|---|
| 只写 outbox | `bus.outbox.enabled=true` | outbox 写入、`ChangePublisher` / `ChangeRecorder` / `BusinessEventPublisher` / `DomainRegistry` | 只需要数据源；Redis、Kafka 可不配 |
| 完整模式 | `bus.enabled=true` | 写入 + relay 投递 + 回填 + 清理 + 监控 | 需要 Kafka 与 Redis（或自备 `RedissonClient` Bean） |

单域用 `bus.domain`，多域用 `bus.domains`，两者互斥。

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

装配要点：

- 定时任务由 starter 自带调度器（`DomainScheduler`，4 线程守护线程池）执行，接入方**不需要** `@EnableScheduling`，也不会顶掉接入方默认调度器。
- Kafka `Producer<String, String>`、`RedissonClient` 缺失时由 starter 自动创建；接入方已有同类型 Bean 时复用。
  - 自动创建 Kafka Producer 时固定 `enable.idempotence=true`、`acks=all`、`max.in.flight.requests.per.connection=5`、`linger.ms=20`、`delivery.timeout.ms=30000`、`request.timeout.ms=10000`、`max.block.ms=10000`，`bus.kafka.properties` 可在其上覆盖；`bootstrap.servers` 取 `bus.kafka.bootstrap-servers`。
  - 自动创建 Redisson 仅支持单机（读取 `spring.data.redis.host/port/url/database/password` 等）；集群/哨兵请自行提供 `RedissonClient` Bean。
- 两个开关都关闭时，`DisabledBusAutoConfiguration` 仍提供空实现的 `ChangePublisher`、`ChangeRecorder`、`BusinessEventPublisher`、`DomainRegistry`，业务代码可直接注入、调用无副作用（`ChangeRecorder.isEnabled()==false`）。
- 总线开启但 `DomainRegistry.recorder(domain)` 传入未配置的域时，不记录并输出「总线告警」日志，避免域名写错后变更无声丢失。
- 显式绑定数据源：`bus.datasource-bean` 指定一个 `DataSource` Bean 名后，starter 为该数据源创建专用 `SqlSessionFactory`、`SqlSessionTemplate`、Mapper 与 `TransactionTemplate`，建表与 relay 也使用该数据源，不依赖全局唯一的 `SqlSessionFactory` / `PlatformTransactionManager`，也不会把总线 Mapper 注册到主库的 MyBatis 会话。未配置时沿用原有装配（`MapperScannerConfigurer` 自动扫描 starter Mapper，无需接入方 `@MapperScan`）。
  - 业务行与 outbox 必须位于同一个数据库、同一个 Spring 事务。绑定的数据源应是业务写事务实际使用的可写池；如果业务写仍走只读主库，仅把 outbox 指向另一个可写池，两条连接无法原子提交，starter 不为这种跨库写入提供原子性。
  - 只负责投递但没有业务写的独立 relay 进程也可绑定可写池，并配置 `bus.enabled=true` + 所需 `bus.domain` / `bus.domains` / `bus.relay-domains`。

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

约束：域名只允许字母、数字、下划线、中划线，最长 32 位，须与 `bus.domain` / `bus.domains` 一致（消费端同样使用该域）。

### 3.2 租户级数据域（推荐）

多数主数据按租户下发。继承 `TenantDataDomain<P>`，业务 Mapper 继承 `TenantSnapshotReader<P>` 并实现四条查询即可：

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

对应的 MyBatis XML（示例）：

```xml
<select id="selectSnapshots" resultType="com.example.bus.ExampleProduct">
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
- 四条查询运行在调用方事务或回填线程内，必须同数据源、只读、无远程调用。
- 若业务启用了 MyBatis-Plus 租户插件，回填线程与 relay 没有登录上下文，Mapper 方法需标注 `@InterceptorIgnore(tenantLine = "true")`（或在 SQL 中显式按租户条件查询）。
- starter 在调用 `selectSnapshots` 前已按 500 分批，Mapper 内部无需再分批。
- 即使某个域配置为 `ID` 模式，`selectSnapshots` 仍需提供：回填分页与提交后 relay 回查都会使用。

### 3.3 自定义范围的数据域

需要按「租户 → 范围（如项目）→ 主键」三级回填时，直接实现 `DataDomain<P>`：

```java
public interface DataDomain<P> {
    String domain();
    Map<Long, P> loadSnapshot(Collection<Long> ids);                        // 同事务读整行（含逻辑删行）
    Long nextTenant(Long afterTenantId);                                    // 大于 afterTenantId 的最小租户
    Long nextScope(Long tenantId, Long afterScopeId, Collection<Long> scopeIds);
    List<Long> pageIds(Long tenantId, Long scopeId, Long afterId, int limit);
    long count(Long tenantId, Collection<Long> scopeIds);                   // 进度估算，可非精确
}
```

`TenantDataDomain` 是 `DataDomain` 的租户级实现：范围固定为租户自身（`nextScope` 第一次返回 `tenantId`，之后返回 `null`），`count` 收到非空 `scopeIds` 会抛 `BusinessException` 拒绝。

### 3.4 完整模式与只写模式的差异

- `bus.enabled=true` 且该域未被 `bus.relay-domains` 排除时：每个域必须有一个 `DataDomain` Bean，启动时 `DomainComponentsFactory` 会校验；否则报「数据域 xxx 没有对应的 DataDomain」。
- 只写 outbox 模式（`bus.outbox.enabled=true` 且 `bus.enabled=false`）或 `relay-domains` 排除的域：不要求 `DataDomain` Bean。此时 `ChangePublisher.publish` 与 `ChangeRecorder.recordReload/loader` 在 PAYLOAD 模式需要按主键读快照，运行到时会因此报错；应使用 `ChangeRecorder.record(tenantId, id, op, snapshot)` 显式传入快照，或 `BusinessEventPublisher`。

## 4. 在业务事务内发布变更

### 4.1 主 API：`ChangePublisher`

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

| 方法 | 说明 |
|---|---|
| `publish(DomainKey<P> key, Long tenantId, Collection<Long> ids, Operation op)` | 发布新增或修改，`op` 只接受 `CREATE` / `UPDATE`；PAYLOAD 模式会调用该域 `DataDomain.loadSnapshot(ids)` 读取最终快照，查不到任一主键抛 `BusinessException` |
| `delete(DomainKey<?> key, Long tenantId, Collection<Long> ids)` | 发布删除；消息 payload 为空对象 `{}`，不要求业务行仍存在 |

规则与行为：

- **必须先写业务表，再发布，且处于同一个真实 Spring 事务内**；没有真实事务（或只读事务）抛 `IllegalStateException`，业务行与 outbox 同事务提交/回滚。
- 发布的主键应是本事务改过或锁住的行。starter 会在事务 `beforeCommit` 阶段按主键升序锁版本行。
- 同一事务内同一 `(domain, aggregate_id, source)` 合并为一条 outbox：多次登记合并操作类型（最后一次为 `DELETE` 则为 `DELETE`，否则含 `CREATE` 为 `CREATE`，其余为 `UPDATE`）。
- 同一事务内同一聚合的 `tenantId` 必须一致，否则抛 `BusinessException`。
- 主键自动去重并按升序分批（每批 500）处理，降低并发锁死锁概率；空集合直接忽略。
- PAYLOAD 模式下快照在持有版本锁之后读取（`beforeCommit`），确保读到本事务未提交的最终状态；序列化后超过该域消息上限（默认 200 KiB）在事务内抛 `BusinessException`。
- ID 模式下事务内只把主键写入 outbox（`payload_json={}`、`schema_version=3`），提交后 relay 回查完整行再投递；`ChangePublisher.publish` 在 ID 模式下不调用 `loadSnapshot`。
- 总线关闭或域未配置时 `publish` / `delete` 不抛错、不记录（`ChangeRecorder.isEnabled()` 为 false 时直接返回）。

### 4.2 显式快照：`ChangeRecorder`

已有现成快照、不想再查库时直接使用 `ChangeRecorder`（默认绑定 `bus.domain` / `bus.domains[0]`；多域按 `registry.recorder(domain)` 获取）：

```java
recorder.record(tenantId, aggregateId, Operation.UPDATE, snapshot);      // 显式传快照
recorder.record(tenantId, Map<Long, P> snapshots, Operation.UPDATE);      // 批量
recorder.record(tenantId, aggregateId, Operation.UPDATE, id -> load(id)); // 事务内 loader 重载
```

- `ChangeRecorder` 无需对应 `DataDomain`，但快照同样必须在事务内真实可用；`loader` 只读、同数据源、无远程调用，在锁版本之后调用，返回空视为查不到并抛 `BusinessException`。
- 显式快照同样受该域消息上限校验；`record(tenantId, snapshots, op)` 空 Map 直接忽略。
- 合并规则、tenant 一致性、版本锁与 `ChangePublisher` 相同。
- ID 模式下即使传入显式快照也不会写入 outbox，只保留主键；提交后仍由 relay 回查。

### 4.3 发布不带数据快照的业务事件：`BusinessEventPublisher`

通用业务事件不要求定义 `DataDomain`、不要求存在对应业务行，也不会按聚合合并：

```java
private static final DomainKey<Object> ORDER_EVENTS = DomainKey.of("order-events", Object.class);

@Transactional(rollbackFor = Exception.class)
public void pay(long orderId, long tenantId) {
    orderMapper.markPaid(orderId, tenantId);
    String eventId = events.publish(ORDER_EVENTS, tenantId, orderId,
            Map.of("type", "OrderPaid", "orderId", orderId, "paidAt", LocalDateTime.now()));
    auditMapper.record(tenantId, "OrderPaid", eventId);
}
```

- `domain` 必须是 `bus.domain(s)` 中已配置的事件域，决定 topic；未配置该域时不写入并返回 `null`。
- `eventKey` 是分区键，映射到信封 `aggregateId`，同一键进入同一 Kafka 分区。
- 一次调用写一条独立 outbox，返回稳定事件 ID（即 outbox 主键）；同一事务内对同一键发布两条事件会得到两个不同 ID，`aggregateVersion` 依次递增。信封 `op` 固定为 `UPDATE`、`source` 为 `CHANGE`，载荷保持调用方给出的 JSON **对象**（数组或标量会被拒绝）。
- 事件域必须使用 `PAYLOAD` 模式；ID 模式依赖快照回查，调用时抛 `IllegalStateException`。调用必须处于真实 Spring 事务内。
- 事件类型没有单独的协议字段，应约定为载荷中的稳定字段（如 `type`），或按事件类型拆分已配置的域。消费方使用 `ChangeHandler` 或 `NotificationHandler` 读取 `Change.getPayload()`；不要为事件域绑定镜像表，也不要把事件载荷与普通数据同步快照混用同一域。
- 并发事务的调用先后不等于数据库提交先后。需要严格业务定序时，由事件载荷携带业务序号并在消费端处理，不能只依赖 `aggregateVersion` 或 Kafka 分区顺序。

## 5. 生产端数据表与建表

生产库需要 4 张表，DDL 唯一来源在 starter jar 的 `META-INF/data-sync/`：

| 表 | 脚本 | 用途 |
|---|---|---|
| `bus_aggregate_version` | `002-bus-aggregate-version.sql` | 同聚合事务内版本计数；写入前按主键升序锁行 |
| `bus_outbox` | `001-bus-outbox.sql` | 事务内事件与 relay 领取队列；含 `idx_claim`、`idx_aggregate_open`、`idx_lease`、`idx_lag`、`idx_cleanup` |
| `bus_dead_letter` | `004-bus-dead-letter.sql` | 不可重试或重试超限事件，保留原 `event_id` |
| `bus_republish_batch` | `005-bus-republish-batch.sql` | 分块回填批次、游标与进度 |

**新库执行顺序**：`002` → `001` → `004` → `005`（版本表被 outbox 写入依赖）。各表均含 `created_time` / `updated_time` 与 `is_deleted`，字符集 `utf8mb4`；创建人/更新人由接入方业务表自行保存。

### schema-update 行为

- 默认 `bus.schema-update=false`：启动不执行 DDL，接入方按顺序手工执行脚本（可从 jar 中 `META-INF/data-sync/` 复制）。`ProducerSchemaInitializer.validate(JdbcTemplate)` 可只读检查缺表与缺列，适合手工迁移或发布前调用。
- 设为 `true` 时启动只创建**缺失**的表（已有表跳过，不补列不补索引），随后校验四张表的必需列；旧表缺列时启动失败并列出 `表.列`，不会带着不完整结构运行到首次写入。需要可写 `DataSource`、默认库（JDBC URL 指定库名）与 DDL 权限。
- `bus.outbox.enabled=true` 与 `bus.enabled=true` 两种模式下 `bus.schema-update` 都生效。

### 关键字段

`bus_outbox` 常用列：

| 字段 | 说明 |
|---|---|
| `id` / `event_id` | 雪花主键，同时作为事件稳定身份；重发与死信重放保持不变 |
| `tenant_id` / `domain` / `aggregate_id` / `aggregate_version` | 租户、域、聚合主键、聚合版本；`(domain, aggregate_id, aggregate_version)` 唯一 |
| `shard` | `floorMod(aggregateId, shardCount)`；修改分片数前必须清空未完成行 |
| `op` / `source` | `CREATE/UPDATE/DELETE/SNAPSHOT` 与 `CHANGE/REPUBLISH` |
| `payload_json` | PAYLOAD 为完整快照；ID 模式登记时 `{}`，由 relay 回查后填充 |
| `schema_version` | `2`（PAYLOAD）或 `3`（ID 待回查）；Kafka 信封固定 2 |
| `status` | `0=PENDING 1=SENT 2=MERGED(保留) 3=DEAD 4=INFLIGHT 5=RETRY` |
| `attempts` / `next_attempt_at` / `claim_token` / `lease_until` / `sent_time` / `last_error` | 重试、租约与诊断字段 |
| `is_deleted` / `created_time` | 终态置 1 逻辑删除；`created_time` 用于 lag 计算与清理 |

## 6. 运行机制要点

完整时序、状态机与 SQL 语义见[架构与设计原理](/guide/architecture)。这里列出接入时最需要知道的结论：

### 6.1 事务内写入（`outbox` 包）

1. `ChangeRecorder` 通过 `TransactionSynchronizationManager` 绑定 `Buffer`，在 `beforeCommit` 阶段执行写入；`OutboxWriter` 再次检查真实事务。
2. `AggregateVersionLocker` 按主键升序分批（500），用 `INSERT ... ON DUPLICATE KEY UPDATE` 占位并持有 `bus_aggregate_version` 行写锁，再统一 `version+1` 取回新版本。
3. PAYLOAD 在锁版本后调用 `loadSnapshot`/loader 读取最终快照并校验大小；`OutboxWriter.writeRows` 生成雪花 `event_id`，写入 `bus_outbox`（`status=0`）。
4. `OutboxNotification` 在 `afterCommit` 唤醒 relay；`RealtimeOverrideTracker` 也在 `afterCommit` 标记实时覆盖（回滚不标记）。

### 6.2 relay 投递（`delivery` 包）

- 每分片一个线程；Redisson 分片锁 `bus:relay:{domain}:{shard}` 使用看门狗自动续期。
- 领取按同聚合队头 + 三级优先级（重试回收 → CHANGE → REPUBLISH），单条查询 `LIMIT` 后以条件更新置 `INFLIGHT` 与 `lease_until = NOW(3)+leaseMs`；并发竞争更新行数不足时整事务回滚重试，不使用行锁查询。
- 发送前/等待期间按 `renewIntervalMs` 续租；续租失租超过 `renewStaleMs` 则本轮不回写。
- ID 模式在领取后、发送前批量回查（`IdSnapshotHydrator`）；`DELETE` 不回查；回查失败或缺行按可重试处理，不会把 `{}` 投递到 Kafka。
- `MessageDispatcher` 以 `key=aggregateId`、`value=EnvelopeCodec.write(envelope)` 异步提交并 `flush()`；信封超过该域消息上限或组装异常直接判不可重试。
- 结果分类回写：`SENT` 或 `RETRY`（`next_attempt_at = NOW(3) + 退避`）或 `DEAD` + 死信表（同事务）。`attempts > max-attempts` 转死信。
- 调度器每 5 秒回收过期 INFLIGHT 租约；每秒执行 `DeliveryMonitor.check()`（指标与告警）以及各域回填 `tick()`。
- 收到停机信号时 `RelayWorker.stop` 先停止领取并等待在途发送（`stop-wait-ms`，默认 35 秒），超时中断；`ProducerLifecycle` 的 phase 大于调度器，保证先停 relay 再停调度器。

### 6.3 死信与人工重放

不可重试错误或重试超限的事件进入 `bus_dead_letter`，对应 outbox 行置 `DEAD` 且 `is_deleted=1`。

```java
List<DeadLetter> letters = deadLetterService.listPending("example-product", 100); // limit 限制到 1~1000
boolean ok = deadLetterService.replay(letter.getId());
```

- 重放保留原 `event_id`：原 outbox 行仍在（按 `event_id` 匹配，含终态逻辑删行）则原地复位为 `PENDING`、`attempts=0`、`is_deleted=0` 并清空租约/错误，重算分片；原行已被物理清理则按死信快照重建一行。
- 重放幂等：`replay_status != 0` 返回 `false`。
- 重放后若再次进入死信，同一 `(domain, event_id)` 的死信行会复位为待重放，可再次调用 `replay`。
- 重建行依赖 `SnowflakeIdGenerator`（或 `event_id` 为数字），可通过自定义 `SnowflakeIdGenerator` Bean 接入自有发号器。
- Starter 不暴露 HTTP 接口；接入服务自行按鉴权与租户归属暴露查询/重放接口。

### 6.4 全量重发（回填）

库 API，**不定义 HTTP 路径**，由接入业务服务暴露接口并按登录上下文传入租户（租户不得信任客户端入参）：

```java
@RestController
public class RepublishController {
    private final DomainRegistry registry;

    @PostMapping("/api/v1/republish")
    public RepublishBatchView createRepublishBatch(@RequestBody RepublishCommand cmd) {
        long tenantId = TenantContext.requireTenantId(); // 从登录上下文获取，禁止信任请求体
        RepublishRequest request = new RepublishRequest();
        request.setDomain("example-product");
        request.setNightOnly(false);          // 默认 true（仅夜间窗口执行）
        // request.setScopeIds(...);          // 可选，最多 500 个
        return registry.republishService("example-product").createManual(tenantId, request);
    }

    @GetMapping("/api/v1/republish/{batchId}")
    public RepublishBatchView getRepublishBatch(@PathVariable long batchId) {
        long tenantId = TenantContext.requireTenantId();
        RepublishQuery query = new RepublishQuery();
        query.setBatchId(batchId);
        query.setDomain("example-product");
        return registry.republishService("example-product").get(tenantId, query);
    }
}
```

行为摘要：

- `createManual` 立即建 `WAITING` 批次并同步估算 `totalCount`（只用于进度展示）；`nightOnly` 为 true 的批次只在 `bus.republish.window-start ~ window-end` 内执行，窗口外处于 `PAUSED`。
- `BackfillExecutor` 按 `bus.republish.*` 的速率、分页、背压、预算推进：按「租户 → 范围 → 主键」游标处理。PAYLOAD 调用 `DataDomain.loadSnapshot` 读当前整行后写 outbox；ID 模式只登记主键。随后都由 relay 投递完整快照（`op=SNAPSHOT`、`source=REPUBLISH`、版本继续递增）并推进游标。
- 手动批次优先于定期批次；同批次页面写入失败会累加 `fail_count`，连续失败达到 `max-fail-count` 置 `FAILED`，否则下次从游标继续。
- 快照窗口内同进程出现实时 `CHANGE` 的聚合由 `RealtimeOverrideTracker` 跳过；跨实例由消费端版本条件兜底。
- 批次状态：`WAITING(0)`、`RUNNING(1)`、`PAUSED(2)`、`DONE(3)`、`FAILED(4)`；进入终态写入 `finished_time`。
- 定时批次：`bus.republish.enabled=true` 时按 `cron` 尝试建批，但已有未完成定期批次或距上一个完成不足 `interval-days` 天时不建。
- 重发事件与实时事件共用同一 outbox 与 relay；`event_id` 每次回填新生成。消费端/通知端需要按 `source=REPUBLISH`、`op=SNAPSHOT` 区分处理。
- 用户查询批次时，`RepublishService.get` 校验批次所属域；手动批次还会校验租户归属，不属于当前租户或不存在的批次统一按 `NotFoundException` 处理。

### 6.5 清理

- 进入终态（`SENT`/`DEAD`）即逻辑删除（`is_deleted=1`），保留窗口内不物理删除。
- `bus.cleanup` 默认开启，按 cron（时区取 `bus.republish.zone`）+ Redisson 锁 `bus:cleanup:{domain}` 分批逻辑删除：过期 outbox 已处理行（按 `created_time` 与 `retain-days`）、已处理死信（`replay_status<>0`，按 `dead-retain-days`）、`DONE` 批次（按 `finished_time` 与 `batch-retain-days`）；每轮最多 100 批。
- 清理只置 `is_deleted=1`，不物理删除历史行。

### 6.6 可观测

指标前缀默认 `bus`（`bus.metrics-prefix`），需要 `MeterRegistry`（无则指标为空实现，不影响功能）：

| 指标 | 说明 |
|---|---|
| `{prefix}.outbox.pending{domain}` | 未投递行数（`PENDING`/`RETRY` 且未逻辑删除） |
| `{prefix}.outbox.lag.seconds{domain}` | 最老未投递事件年龄（秒），无积压时无值 |
| `{prefix}.outbox.dead{domain}` | 尚未重放的死信条数（`status=3`，含 `markDead` 已置 `is_deleted=1` 的行） |
| `{prefix}.sent{domain}` / `{prefix}.retry{domain}` / `{prefix}.dead{domain}` | 投递成功 / 可重试失败 / 进入死信计数 |

`DeliveryMonitor` 每秒执行一次：刷新上述指标；lag 超过 `alert-pending-seconds`、存在死信、待发送重试次数达到 `alert-retry-count` 时输出 `ERROR` 级「总线告警」日志。其它关键失败路径（relay 异常、失租、死信、租约回收、清理/建批失败、唤醒订阅断开）也会输出「总线告警」日志。

## 7. 配置项参考

前缀 `bus`。所有阈值都是可配置默认值，不代表权威取值，上线前请按自身 SLO 评估。

### 7.1 基础与域

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `bus.enabled` | `false` | 完整模式总开关（写入 + relay + 回填 + 清理 + 监控） |
| `bus.outbox.enabled` | `false` | 只写 outbox 模式开关（Redisson/Kafka 可不配） |
| `bus.domain` | - | 单域域名；与 `bus.domains` 互斥；开启任一模式后必填其一 |
| `bus.domains` | - | 多域域名列表；与 `bus.domain` 互斥 |
| `bus.relay-domains` | 空（全部已配置域） | 仅由本进程承担 relay、回填、清理和监控的域；其它域仍可写 outbox。需要 `bus.enabled=true` 且列出的域必须在 `bus.domain(s)` 中 |
| `bus.producer` | `spring.application.name` | 写入 outbox/信封的原始写入方；缺失时回退 `unknown` |
| `bus.datasource-bean` | 空 | 显式绑定一个 `DataSource` Bean 名，由 Starter 创建专用 MyBatis 会话、Mapper 与事务模板，建表与 relay 也使用该数据源；业务事务必须使用同一数据源 |
| `bus.metrics-prefix` | `bus` | 指标前缀 |
| `bus.schema-update` | `false` | 启动创建缺失的生产端总线表（已有表跳过），随后校验必需列 |
| `bus.payload-mode` | `PAYLOAD` | 单域默认投递模式：`PAYLOAD` 或 `ID` |
| `bus.domain-payload-modes.<domain>` | - | 多域按域覆盖投递模式（优先级高于 `payload-mode`） |
| `bus.domain-max-message-bytes.<domain>` | 继承 publisher 上限 | 按域设置单条消息上限；实时写入与 PAYLOAD 回填在推进版本前拒绝超限载荷；上限加 16 KiB 请求预留不能超过 KafkaProducer `max.request.size`，Broker 的 `message.max.bytes` 也需同步配置 |

### 7.2 Kafka

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `bus.kafka.bootstrap-servers` | - | Kafka 地址；完整模式必填 |
| `bus.kafka.topic` | 按域名推导 | 仅单域生效；默认 `bus.v1.{domain}` |
| `bus.kafka.properties` | 空 | 覆盖/追加 Kafka Producer 原生配置（如安全认证、`delivery.timeout.ms`、`max.request.size`） |

### 7.3 Relay 与重试（`bus.publisher.*`）

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `batch-size` | `500` | 单次领取批量，1~1000 |
| `shard-count` | `8` | 分片数，必须大于 0；多实例同域须保持一致，禁止在未完成行存在时修改 |
| `lease-ms` | `45000` | INFLIGHT 行租约毫秒数；必须 ≥ `delivery.timeout.ms + 5000` |
| `renew-interval-ms` | `500` | 租约续租间隔；满足 `0 < renew < lease/2` |
| `renew-stale-ms` | `2000` | 续租判定失租阈值；满足 `renew-interval < stale < lease` |
| `scan-interval-ms` | `1000` | 兜底轮询间隔 |
| `stop-wait-ms` | `35000` | 停机等待在途发送的毫秒数 |
| `max-message-bytes` | `204800` | 快照/信封单条 UTF-8 字节上限（200 KiB）；可按域覆盖 |
| `base-backoff-ms` | `1000` | 重试退避基数，≥ 1 |
| `max-backoff-ms` | `30000` | 重试退避上限，≥ base |
| `jitter-ratio` | `0.2` | 退避抖动比例，0~1 |
| `max-attempts` | `10` | 最大尝试次数，超过转死信 |
| `alert-retry-count` | `5` | 待发送重试次数告警阈值 |
| `alert-pending-seconds` | `10` | outbox lag 告警阈值（秒） |
| `notify-topic` | `bus:outbox:{domain}` | Redisson 广播唤醒频道 |
| `worker-id` | 随机 | 雪花机器号 0~2047；多实例部署建议显式唯一 |

### 7.4 回填（`bus.republish.*`）

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `enabled` | `false` | 是否按 cron 自动创建定期回填批次 |
| `cron` | `0 0 1 * * ?` | 定期建批 cron（时区取 `zone`） |
| `zone` | `Asia/Shanghai` | 回填时区（window / cron / 批次时间 / 清理 cron） |
| `interval-days` | `30` | 定期批次最小间隔天数，≥ 1 |
| `rate-per-second` | `50` | 回填速率（行/秒），≥ 1 |
| `page-size` | `1000` | 每页读取主键数，1~1000；实际每页 `min(page-size, rate-per-second)` 且至少 1 |
| `window-start` | `01:00` | 夜间窗口开始 |
| `window-end` | `07:00` | 夜间窗口结束（start 晚于 end 表示跨天） |
| `backpressure` | `5000` | REPUBLISH 未投递行达到该值暂停回填 |
| `max-fail-count` | `3` | 批次连续失败上限，达到置 FAILED |
| `run-budget-ms` | `60000` | 单次 tick 执行时间预算 |
| `lock-key` | `bus:republish:{domain}` | 回填执行锁键；定期建批锁在其后追加 `:create` |

### 7.5 清理（`bus.cleanup.*`）

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `enabled` | `true` | 是否执行清理 |
| `cron` | `0 30 3 * * ?` | 清理 cron（时区取 `bus.republish.zone`） |
| `retain-days` | `7` | outbox 已处理行保留天数 |
| `dead-retain-days` | `30` | 已处理死信保留天数 |
| `batch-size` | `5000` | 每批清理行数 |
| `batch-retain-days` | `180` | `DONE` 批次保留天数 |
| `lock-key` | `bus:cleanup:{domain}` | 清理锁键 |

### 7.6 启动校验（启动即失败）

- `bus.domain` 与 `bus.domains` 同时配置 / 都未配置 / 含空或重复域名 / 域名非法；
- 配置 `bus.relay-domains` 但未开启 `bus.enabled` / 含未配置域；
- `bus.enabled=true` 缺少 `RedissonClient` 且无法自动创建、缺少 Kafka `bootstrap-servers`；
- `bus.schema-update=true` 缺少数据源，或旧表缺列；
- `payload-mode` / 按域模式不是 `PAYLOAD`/`ID`；按域最大字节配置了未配置的域或值 ≤ 0；
- `shard-count <= 0`、`batch-size` 或 `page-size` 不在 1~1000、`rate-per-second/interval-days/max-fail-count/run-budget-ms < 1`、时区非法、退避参数非法、`worker-id` 越界、清理参数非法；
- `lease-ms` 小于实际 `delivery.timeout.ms + 5000`、续租区间不满足约束；最大按域消息上限 + 16 KiB 超过 KafkaProducer `max.request.size`；
- 启动域时存在与当前 `shard-count` 不一致的未完成 outbox 行。

## 8. 扩展点

| 扩展点 | 方式 | 是否可替换默认实现 | 说明 |
|---|---|---|---|
| 数据域查询 | 实现 `DataDomain<P>` 或继承 `TenantDataDomain<P>` 并注册为 Bean | 完整模式下必须提供（每个域一个） | 按主键快照、relay 回查、回填遍历都走这一入口 |
| 租户级读取 SQL | Mapper 继承 `TenantSnapshotReader<P>`，写 4 条查询 | 必须提供（使用 `TenantDataDomain` 时） | 与 `TenantDataDomain` 配套 |
| 快照显式登记 | 注入 `ChangeRecorder` | 可选 | 已有快照不重查；支持批量与事务内 loader |
| 雪花 ID | 自定义 `SnowflakeIdGenerator` Bean | 是（`@ConditionalOnMissingBean`） | 接入自有发号服务；位布局需保持兼容（时间戳左移 23 位） |
| Kafka Producer | 自定义 `Producer<String, String>` Bean | 是（`@ConditionalOnMissingBean(Producer.class)`） | 复用已有 Producer（含自定义安全配置/拦截器）；只能存在一个或加 `@Primary` |
| Redis 客户端 | 自定义 `RedissonClient` Bean | 是（`@ConditionalOnMissingBean`） | 集群、哨兵、密码、自定义编解码时自行提供 |
| 事务模板 | 自定义名为 `busTransactionTemplate` 的 `TransactionTemplate` Bean | 是（`@ConditionalOnMissingBean(TransactionTemplate.class)`，且未绑定 `bus.datasource-bean`） | 默认按容器 `PlatformTransactionManager` 创建；域工厂按名称注入该 Bean，覆盖时必须绑定 outbox 所在数据源 |
| 死信服务 | 自定义 `DeadLetterService` Bean | 是（`@ConditionalOnMissingBean`） | 覆盖默认重放逻辑需保持原 `event_id` 与幂等约束 |
| 指标 | 提供 `MeterRegistry` Bean | 可选 | 自动注册生产端指标 |
| 投递模式 | `bus.payload-mode` / `bus.domain-payload-modes.<domain>` | 配置 | 按域选择 PAYLOAD 或 ID 模式 |
| 多域 | `bus.domains` + 多个 `DataDomain` Bean | 配置 | 每域独立的 relay、回填、清理、锁与 topic |
| 重发/死信接口 | 在业务服务暴露 HTTP 接口，调用 `DomainRegistry.republishService(domain)`、`DeadLetterService` | 业务自建 | Starter 不定义 HTTP 路径；租户从登录上下文取得 |
| 数据源绑定 | `bus.datasource-bean` | 配置 | 多数据源或主库只读时使用 |

### 8.1 场景：接入新数据域

1. 在共享契约模块定义 `DomainKey<P>` 与快照类型 `P`（消费端复用同一类与字段名）。
2. 提供 `DataDomain<P>` Bean（租户级继承 `TenantDataDomain`，Mapper 继承 `TenantSnapshotReader`）。
3. `bus.domains` 追加域名（单域改 `bus.domain`），若替换投递模式配 `bus.domain-payload-modes.<domain>`。
4. 消费端注册对应 `MirrorDefinition` Bean（或 `ChangeHandler` / `NotificationHandler`）并开启对应域；两端域名与 topic 必须一致。
5. 需要回填时，该域自动获得独立的回填/清理/锁键。

### 8.2 场景：自有发号器 / 集群 Redis / 已有 Kafka Producer

三个 Bean 都是条件装配，接入方声明后 starter 不再自动创建：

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

注意：`MessageDispatcher` 固定以 String key/value 发送并调用 `flush()`，自定义 Producer 的序列化器必须是 String 类型且保持 `delivery.timeout.ms` 与 `bus.publisher.lease-ms` 的约束关系；容器内存在多个 `Producer<String, String>` Bean 时按类型注入会冲突，请只声明一个或使用 `@Primary`。

自定义 `TransactionTemplate`（Bean 名 `busTransactionTemplate`）用于域工厂创建的非 Bean 组件（relay 状态推进、回填页写入）显式划定事务边界：默认按容器 `PlatformTransactionManager` 创建；若覆盖，必须绑定 outbox 表所在数据源，否则这些写入与业务事务可能落在不同数据源。

### 8.3 场景：扩展或接管死信重放

需要自定义人工重放流程（如批量重放、审批、忽略标记）时，提供自己的 `DeadLetterService` Bean（或在其外层做业务封装，直接注入默认 Bean 调用 `listPending` / `replay` 也可）：

```java
@Bean
DeadLetterService deadLetterService(DeadLetterMapper mapper, OutboxStore outboxStore,
                                   SnowflakeIdGenerator ids, SyncProperties properties) {
    return new DeadLetterService(mapper, outboxStore, ids, properties.getPublisher().getShardCount());
}
```

约束：重放必须复用原 `event_id`、保持幂等（`replay_status != 0` 不重复处理），且复位后的行需满足 relay 的领取条件（`status=PENDING`、`is_deleted=0`、`next_attempt_at<=NOW(3)`、正确的 `shard`）。

### 8.4 场景：多域与分区范围回填

- 多域：`bus.domains` 列出全部域名，每个域一个 `DataDomain` Bean；topic、广播频道、分片锁、回填锁、清理锁都按 `{domain}` 隔离（`bus.kafka.topic` 在多域下不生效，均按 `bus.v1.{domain}` 推导）。
- 分区范围回填：实现 `DataDomain<P>`，在 `nextScope` / `pageIds` / `count` 中按业务范围（如项目）遍历；`RepublishRequest.scopeIds` 传入范围主键（最多 500 个），`count` 在 `scopeIds` 非空时必须按范围统计；`TenantDataDomain` 不支持范围限定会拒绝。
- 拆分投递进程：当写库与投递需要分离时，写入方配置 `bus.outbox.enabled=true`（或 `bus.enabled=true` 但 `bus.relay-domains` 不包含该域），独立 relay 进程配置 `bus.enabled=true` + 相同 `bus.datasource-bean` / Kafka / Redis + `bus.relay-domains` 包含目标域。写入方不启动该域的 relay，但 outbox 行仍被对方领取。

### 8.5 场景：按域切换 ID 模式

`bus.domain-payload-modes.<domain>: ID` 后，该域事务内只把主键写入 outbox（`payload_json={}`）。提交后 relay 回调该域 `DataDomain.loadSnapshot`，把完整快照放进 Kafka。消费端与 PAYLOAD 模式相同，直接写镜像，不需要回查生产端。同一进程可以按域混用两种模式。ID 模式适合快照较大、不宜放进业务事务的场景。

### 8.6 生产端不可扩展的边界

- 没有自定义 relay 传输通道的 SPI；替换 Kafka 只能通过自定义 `Producer<String, String>` Bean，不能替换领取/重试/状态推进逻辑。
- `ChangePublisher`、`ChangeRecorder`、`DomainRegistry` 在总线开启时由 starter 无条件装配，不支持以同类型 Bean 覆盖；只能通过配置、`DataDomain` / `Producer` 等上游 Bean 影响行为。
- 重试次数、退避、租约、分片数、清理保留窗口等只能通过 `bus.*` 配置调整，没有自定义策略类；物理清理未实现。
- starter 不提供 HTTP 接口，重发/死信/批次查询必须由接入服务按自身鉴权与租户归属规则暴露。
- `bus.schema-update` 不修改已有表结构，升级表结构需手工执行 DDL。
