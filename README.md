# data-sync-bus

**业务变更总线（Spring Boot Starter）：既做数据同步下发，也做消息通知。**

> **完整文档（VitePress 站点）**：https://yuan686.github.io/data-sync-bus/
>
> - [项目总览](https://yuan686.github.io/data-sync-bus/guide/overview) · [架构与设计原理](https://yuan686.github.io/data-sync-bus/guide/architecture) · [快速上手](https://yuan686.github.io/data-sync-bus/guide/quick-start)
> - [公共契约与线协议](https://yuan686.github.io/data-sync-bus/guide/protocol) · [生产端 Starter](https://yuan686.github.io/data-sync-bus/guide/producer) · [消费端 Starter](https://yuan686.github.io/data-sync-bus/guide/consumer) · [可靠通知 Starter](https://yuan686.github.io/data-sync-bus/guide/notification)
> - [扩展开发](https://yuan686.github.io/data-sync-bus/guide/extension) · [部署与运维](https://yuan686.github.io/data-sync-bus/guide/operations) · [FAQ](https://yuan686.github.io/data-sync-bus/guide/faq) · [构建、测试与贡献](https://yuan686.github.io/data-sync-bus/guide/contributing)
>
> 文档源码位于 `docs/`。每次推送到 `master` 后，GitHub Actions 工作流 `.github/workflows/deploy-docs.yml` 会自动构建并发布到 GitHub Pages（`gh-pages` 分支），无需手工部署；本地可用 `cd docs && npm run docs:deploy` 作为备用发布方式。

## 项目定位：数据同步 + 消息通知

本仓库不只是一个「数据同步下发组件」，而是一条由业务事务驱动的可靠消息总线：业务在同一个事务里写业务表并登记变更，starter 把变更可靠投递到 Kafka，下游服务订阅后，既可以**同步数据**（写镜像表），也可以**发送消息通知**。两条路径共用同一条可靠链路，区别只在消费端如何处理消息。

| 场景 | 消费端接入方式 | 典型用途 |
|---|---|---|
| **数据同步（镜像下发）** | 声明 `MirrorDefinition`，默认 `writer=jdbc`，starter 按 `aggregate_version` 幂等写入镜像表 | 商品、租户、配置等主数据下发，供下游查询只读副本 |
| **普通通知回调** | 开启数据域并注册 `ChangeHandler`，不声明 `MirrorDefinition`，不写镜像表 | 可接受重复的轻量通知；是否通知、幂等和补偿由业务负责 |
| **可靠通知** | 使用可选 `data-sync-notification-spring-boot-starter` 注册 `NotificationHandler` | 框架负责事务收件箱与通知意图；外部渠道由适配器发送，支持重试、租约和明确的结果状态 |
| **先同步再通知** | 同时声明 `MirrorDefinition` 与同域 `ChangeHandler`（`writer=jdbc`），镜像写入成功后调用处理器 | 下游既要维护镜像，又要据此通知用户或业务方 |

两种场景都由 starter 提供同一套基础能力：业务写库与 outbox 同事务、提交后投递 Kafka、消费端订阅解析、失败重试、位点提交、追平状态、指标与日志。**`ChangeHandler` 路径只保证变更至少一次送达处理器，处理器可能重复执行；需要框架承担本地防重与外部发送调度的，使用可靠通知模块。是否通知、通知谁、用什么模板与渠道、渠道幂等仍由接入方决定。**

边界也要说清楚：

- **不是开箱即用的通知中心**：本仓库不内置短信、邮件、App Push、站内信、IM 等渠道 SDK/适配器，也不负责订阅关系、收件人解析、模板渲染、频控与送达回执；它把业务变更可靠交给 `NotificationHandler` 接受，或交给轻量 `ChangeHandler` 回调，再通过接入方的渠道发送。
- **消息是业务变更快照**：生产端发布的是某个业务聚合的整行快照（删除事件为空对象），不是任意构造的通知文本。通知场景可以直接用业务行做数据域；也可以把「待通知事件/任务」建成独立数据域，随业务事务写入并在处理器里投递。需要判断「变更前 → 变更后」时，要在业务侧保存旧状态，或把变化本身建模成事件行。
- **不承诺 exactly-once 的发送**：Kafka 投递是 at-least-once。可靠通知模块用同一本地事务提交业务结果、收件箱和通知意图，使已接受事件不再重复进入处理器；它不会把短信、推送等外部副作用变成恰好一次，渠道无幂等能力时结果不明不会自动重发。
- **全量回填与实时变更共用状态流**：`source=REPUBLISH`、`op=SNAPSHOT` 仅供数据同步补数。可靠通知默认在进入处理器前登记为已跳过；普通 `ChangeHandler` 仍需自行过滤。默认 `earliest` 只用于状态消费，可靠通知新订阅默认从 `latest` 开始并可显式配置。

> 生产者在业务事务内把变更登记到 outbox：PAYLOAD 写入完整快照，ID 模式只登记主键。starter 内置的有界轮询 relay 按聚合分片把完整快照投递到 Kafka；消费者订阅 MQ。默认按聚合版本幂等写入自己的镜像表；也可只注册 `ChangeHandler`，不落镜像表，由接入方自行判断并发送通知或做其他处理。

本仓库不实现任何业务，也没有内置通知渠道，只把这条「业务事务 → 可靠消息 → 下游处理」的链路封装成可复用的组件，让业务服务不必重复实现 outbox、重试、死信、回填、消费端位点、幂等写入与追平判断。

## 特性

- **事务内 outbox**：业务写业务表，同一事务内登记变更；starter 在同一事务内生成事件 ID、递增聚合版本。PAYLOAD 写入完整快照；ID 模式只登记主键，提交后由 relay 回查完整快照。事务回滚时业务数据与 outbox 一起回滚，不产生消息。
- **按聚合分片投递**：每个分片一个工作线程，Redisson 分片锁竞争归属，单条查询 + 条件更新抢占 `INFLIGHT`，`aggregateId` 作为 Kafka key，保证同聚合有序。
- **有界重试与死信**：可重试失败按指数退避 + 抖动重试；不可重试错误或重试超限进入死信表并保留原 `event_id`，支持人工重放。
- **分块全量回填**：按「租户 → 范围 → 主键」三级游标分页读取当前快照，批量写 outbox 重发，支持定时/手动批次、速率控制、夜间窗口、背压与失败上限。
- **消费端幂等写入**：默认接入方只声明 `MirrorDefinition`，starter 完成订阅、整批写入、按 `aggregate_version` 版本条件更新、位点提交、失败退避、建表补列与追平状态，不需要 inbox 表或消费端死信表。需要不落库的自定义处理时，开启该域并注册 `ChangeHandler`。
- **通知可靠性可选**：普通 `ChangeHandler` 不需要镜像表和数据源，但不提供去重或发送补偿。可选可靠通知模块按需增加收件箱，外部发送时再增加通知意图表，由框架处理事务、发送调度与结果归属；它不内置渠道实现。
- **可观测**：Micrometer 指标（outbox lag / pending / dead / 消费 lag / 连续失败 / 端到端时延等）、「总线告警」日志、可选健康检查项与消息日志回调。

## 技术栈与运行要求

| 项 | 要求 |
|---|---|
| JDK | 21（编译 `--release 21`） |
| Spring Boot | 3.5.x（父 POM 为 `spring-boot-starter-parent:3.5.16`） |
| Maven | 3.9+ |
| 数据库 | MySQL 8（`bus_outbox.payload_json` 使用 `json` 类型、条件更新抢占领取、写入依赖 `ON DUPLICATE KEY UPDATE`） |
| Kafka | 生产端依赖 `kafka-clients`；消费端依赖 Kafka 订阅 |
| Redis | 仅生产端开启 relay/回填/清理时必需（Redisson 分片锁、广播唤醒）；只写 outbox 模式可不连 Redis |
| 其它 | 消费端使用 JDBC 写镜像表，不需要 Redis 与 MyBatis-Plus |

## 模块

```
data-sync-bus/
├── data-sync-common/                             共享契约：MessageEnvelope（v2）、Operation、ChangeSource、PayloadMode、EnvelopeCodec、重发 DTO
├── data-sync-producer-spring-boot-starter/       生产端 Starter：事务内 outbox、relay 投递、死信重放、全量回填、清理、监控（自动装配）
├── data-sync-consumer-spring-boot-starter/       消费端 Starter：订阅、镜像表幂等写入（数据同步）或 ChangeHandler 自定义处理（消息通知）、追平、建表补列、状态与指标（自动装配）
├── data-sync-notification-spring-boot-starter/       可选可靠通知模块：通知处理器、事务收件箱、通知意图、渠道适配器与发送执行器
└── data-sync-example/                            生产者示例与消费者示例（只演示数据同步镜像，不发布）
```

依赖方向单向：`producer-starter → common`、`consumer-starter → common`、`notification-starter → consumer-starter`（并传递依赖 `common`）；生产端与消费端互不依赖，可选通知模块只依赖消费端而不影响生产端。示例模块按角色分别依赖对应 starter，并复用不发布的 `data-sync-example-common`。

| 制品 | 用途 | 主要传递依赖 |
|---|---|---|
| `io.github.yuan686:data-sync-common` | 线协议与共享 DTO | jackson-databind、jackson-datatype-jsr310、swagger-annotations-jakarta、jakarta.validation-api |
| `io.github.yuan686:data-sync-producer-spring-boot-starter` | 生产端 | spring-boot-autoconfigure、spring-tx、mybatis-plus-core/annotation、mybatis-spring、redisson、kafka-clients、micrometer-core、spring-boot-actuator |
| `io.github.yuan686:data-sync-consumer-spring-boot-starter` | 消费端 | spring-boot-autoconfigure、spring-jdbc、kafka-clients、micrometer-core、spring-boot-actuator |
| `io.github.yuan686:data-sync-notification-spring-boot-starter` | 可选可靠通知 | consumer-starter 及公共契约；只使用站内通知时只创建收件箱，外部发送才创建通知意图表 |

两个 starter 都不包含数据库驱动与连接池，由接入工程自行提供（如 `mysql-connector-j`、HikariCP/`spring-boot-starter-jdbc`）。

## 架构与流程

```
业务事务                                   starter                                      consumer-starter
┌────────────────────┐          ┌──────────────────────────────────┐          ┌──────────────────────────────┐
│ 写业务主表          │          │ 每分片线程：Redisson 分片锁        │          │ 单线程拉取（批）              │
│ record(snapshot)   │          │ → 单条查询 + 条件更新抢占领取       │          │ 解析信封 → Change.of          │
│ 写完整快照 + 版本   │─────────▶│ → key=aggregateId 发送 Kafka       │──MQ────▶│ 按版本条件写镜像表            │
│ 写 bus_outbox      │  提交后   │ → 成功/可重试/不可重试 分类推进     │          │ 成功后 commitSync 位点        │
└─────────┬──────────┘  Redisson └──────────────────────────────────┘          └──────────────────────────────┘
          │ 同一事务      广播唤醒
          ▼
  bus_outbox(status=0) + bus_aggregate_version(version+1)
```

- 线协议 topic 默认 `bus.v1.{domain}`，PAYLOAD 与 ID 模式相同，消息 key 为 `aggregateId`。Kafka 消息都带完整快照。
- 投递语义：对外统一表述为 **at-least-once + 消费端幂等 = effectively-once**；不声称端到端 exactly-once。同聚合有序由 Kafka key + `aggregate_version` 保证，不追求跨聚合全局顺序。

同一份变更在下游可以按两种方式消费（不同服务使用各自的消费组即可同时订阅同一个 topic）：

```
Kafka topic bus.v1.{domain}（key=aggregateId）
   ├─ 消费组 A（数据同步服务）  → MirrorDefinition → 按 aggregate_version 幂等写镜像表
   └─ 消费组 B（消息通知服务）  → ChangeHandler   → 业务判断 → 接入方的短信/推送/站内信等渠道
```

「先同步再通知」不是两个消费组，而是在同一个消费域里同时注册 `MirrorDefinition` 和 `ChangeHandler`（`writer=jdbc`）：starter 先幂等写镜像表，成功后调用处理器。通知渠道与通知业务的实现不在本仓库内，见第 8 节。

## 快速开始（运行示例）

仓库自带一对可独立运行的生产者/消费者示例服务，默认连接本机 MySQL（3306）、Redis（6379）、Kafka（9092）。示例 `application.yml` 通过环境变量注入凭据：`DB_PASSWORD`（必填）、`DB_USERNAME`（默认 `root`）、`EXAMPLE_AUTH_TOKEN`（Bearer 令牌）、`EXAMPLE_AUTH_TENANT_ID`（令牌对应的租户 ID）；库名 `example_producer` / `example_consumer` 由 JDBC URL 自动创建。未配置认证令牌时示例服务拒绝所有请求。

```bash
# 1. 安装到本地仓库（显式跳过测试）
mvn clean install "-Dmaven.test.skip=true"

# 2. 注入环境变量（真实密码与令牌不写入仓库）
export DB_PASSWORD='<本机 MySQL 密码>'
export EXAMPLE_AUTH_TOKEN='<自定义联调令牌>'
export EXAMPLE_AUTH_TENANT_ID=1

# 3. 创建示例业务表（示例已开 bus.schema-update=true，总线表会自动建）
mysql -uroot -p"$DB_PASSWORD" example_producer < data-sync-example/producer/src/main/resources/ddl/example_product.sql
mysql -uroot -p"$DB_PASSWORD" example_producer < data-sync-example/producer/src/main/resources/ddl/example_product_detail.sql

# 4. 先启动消费者（端口 9991），再启动生产者（端口 9992）
mvn -pl data-sync-example/consumer -am spring-boot:run
mvn -pl data-sync-example/producer -am spring-boot:run

# 5. 发布一条商品变更（PAYLOAD）和一条详情变更（ID）
AUTH="-H Authorization:Bearer:$EXAMPLE_AUTH_TOKEN"
curl -X POST http://127.0.0.1:9992/api/v1/products "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":1001,"name":"无线鼠标","price":89.00,"counter":0}'
curl -X POST http://127.0.0.1:9992/api/v1/product-details "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":2001,"productId":1001,"title":"无线鼠标详情","content":"静音微动，续航 12 个月。"}'

# 6. 分页查询消费端镜像表
curl "http://127.0.0.1:9991/api/v1/products?pageNo=1&pageSize=20" "$AUTH"
curl "http://127.0.0.1:9991/api/v1/product-details?pageNo=1&pageSize=20" "$AUTH"
```

示例覆盖的联调场景、接口清单与验证 SQL 见下文「示例模块」章节与 `data-sync-example/README.md`。

---

# 生产端 Starter 接入指南

生产端 Starter 负责「业务事务内记录变更 → 可靠投递 Kafka」，并附带死信重放与全量回填能力。数据同步与消息通知在生产端没有区别，都是把业务变更写入 outbox 并投递。

## 1. 引入依赖

```xml
<dependency>
    <groupId>io.github.yuan686</groupId>
    <artifactId>data-sync-producer-spring-boot-starter</artifactId>
    <version>1.0.5</version>
</dependency>
```

接入工程需要提供：`DataSource`、MyBatis（或 MyBatis-Plus，starter 内置依赖 MyBatis-Plus 注解与 `mybatis-spring`）、Spring 事务管理器。

## 2. 开启配置

生产端有两级开关：

| 模式 | 配置 | 装配内容 | 额外要求 |
|---|---|---|---|
| 只写 outbox | `bus.outbox.enabled=true` | outbox 写入、`ChangePublisher`/`ChangeRecorder`/`BusinessEventPublisher`/`DomainRegistry` | 只需数据源；Redis、Kafka 可不配 |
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
- 两个开关都关闭时，`DisabledBusAutoConfiguration` 仍提供空实现的 `ChangePublisher`、`ChangeRecorder`、`BusinessEventPublisher`、`DomainRegistry`，业务代码可直接注入、调用无副作用。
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

### 发布不带数据快照的业务事件

通用业务事件使用 `BusinessEventPublisher`，不要求定义 `DataDomain`、不要求存在对应业务行，也不会按聚合合并：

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

- `domain` 必须是 `bus.domain(s)` 中已配置的事件域，决定 topic；未配置该域时不写入并返回 `null`。`eventKey` 是分区键，映射到信封 `aggregateId`，同一键进入同一 Kafka 分区。
- 一次调用写一条独立 outbox，返回稳定事件 ID（即 outbox 主键）；同一事务内对同一键发布两条事件会得到两个不同 ID，`aggregateVersion` 依次递增。信封 `op` 固定为 `UPDATE`、`source` 为 `CHANGE`，载荷保持调用方给出的 JSON 对象。
- 事件域必须使用 `PAYLOAD` 模式；`ID` 模式依赖快照回查，不适用于没有业务行的通用事件。调用处于真实 Spring 事务内，与业务写入共用事务和数据源。
- 事件类型没有单独的协议字段，应约定为载荷中的稳定字段（如 `type`），或按事件类型拆分已配置的域。消费方使用 `ChangeHandler` 读取 `Change.getPayload()`；不要为事件域绑定镜像表，也不要将事件载荷与普通数据同步快照混用同一域。
- 并发事务的调用先后不等于数据库提交先后。需要严格的业务定序时，由事件载荷携带业务序号并在消费端处理，不能只依赖 `aggregateVersion` 或 Kafka 分区顺序。

## 5. 手动全量重发（回填）

starter 提供库 API，**不定义 HTTP 路径**，由接入业务服务暴露接口并按登录上下文传入租户（租户不得信任客户端入参）：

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

默认 `bus.schema-update=false`：启动不执行 DDL，需接入方按顺序手工执行脚本（可从 starter jar 内 `META-INF/data-sync/` 取出）。设为 `true` 时启动仅自动创建缺失的表（已有表跳过，不补列不补索引），随后检查四张表的必需列；旧表缺列时启动失败并列明 `表.列`，不会带着不完整结构运行到首次写入。需要可写 `DataSource` 与默认库（JDBC URL 指定库名）及 DDL 权限。`bus.outbox.enabled=true` 与 `bus.enabled=true` 两种模式下 `bus.schema-update` 都生效。`ProducerSchemaInitializer.validate(JdbcTemplate)` 可只读检查缺表与缺列，适合在手工迁移或发布前调用。starter 自动注册自身 Mapper 接口并加载同包同名 XML，无需额外 `@MapperScan`。

多数据源或主库只读时，用 `bus.datasource-bean` 指定一个 `DataSource` Bean 名。配置后 Starter 为该数据源创建专用 `SqlSessionFactory`、Mapper 和事务模板，`bus.schema-update` 也在同一数据源建表，不再依赖全局唯一的 `SqlSessionFactory` / `PlatformTransactionManager`，也不会把总线 Mapper 注册到主库的 MyBatis 会话。未配置时完全沿用原有装配方式。

业务行与 outbox 必须位于同一个数据库、同一个 Spring 事务。绑定的数据源应是业务写事务实际使用的可写池；如果业务写仍走只读主库，仅把 outbox 指向另一个可写池，两条连接无法原子提交，Starter 不为这种跨库写入提供原子性。只负责投递但没有业务写的独立 relay 进程也可绑定可写池，并配置 `bus.enabled=true` 与所需的 `bus.domain` / `bus.domains`。

## 8. 生产端运行机制

### 8.1 事务内写入

1. 业务调用 `publish`/`delete`/`record`。
2. 事务 `beforeCommit`：按主键升序向 `bus_aggregate_version` 占位（`INSERT ... ON DUPLICATE KEY UPDATE` 持有行写锁，不存在先插入），再统一 `version + 1` 取回新版本。
3. PAYLOAD 锁版本后再读最终快照（`loadSnapshot` / `loader` / 显式快照）；ID 模式跳过读快照，只保留聚合主键。
4. 生成雪花 `event_id`（同时是 outbox `id`），计算分片 `shard = Math.floorMod(aggregateId, shardCount)`，写入 `bus_outbox`（`status=0 PENDING`，`schema_version=2` 或 ID 模式 `3`，`trace_id` 取事务线程 MDC 的 `traceId`，`producer` 取配置或 `spring.application.name`）。ID 模式的 outbox `schema_version=3` 只标记待回查；投递到 Kafka 的信封仍是 `schemaVersion=2` 完整快照。
5. 事务 `afterCommit`：进程内信号 + Redisson 频道广播 `bus:outbox:{domain}` 唤醒本域 relay；广播失败仅告警，兜底靠轮询扫描。事务回滚不通知。

### 8.2 relay 投递

- 每个分片一个线程（默认 8 分片），先用 Redisson 分片锁 `bus:relay:{domain}:{shard}` 竞争归属（看门狗自动续期），再领取。
- 领取条件：`domain=? AND shard=? AND status IN (0,5) AND is_deleted=0 AND next_attempt_at<=NOW(3)`，单条查询按「重试回收 > CHANGE > REPUBLISH」优先级与 `aggregate_id, aggregate_version, id` 排序 `LIMIT batch-size`，再以 `WHERE status IN (0,5) AND claim_token IS NULL AND next_attempt_at<=NOW(3)` 条件更新置 `INFLIGHT(4)` + `claim_token` + `lease_until`；并发竞争导致更新行数不足时整事务回滚重试。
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
- 清理只置 `is_deleted=1`，不物理删除历史行。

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
| `bus.relay-domains` | 空（全部已配置域） | 仅由本进程 relay、回填、清理和监控的域；其它域仍可写入 outbox，适合按域拆分投递进程，需要 `bus.enabled=true` |
| `bus.producer` | `spring.application.name` | 写入 outbox 的原始写入方，也是历史空值行的回退值；代投 relay 不再覆盖行内写入方 |
| `bus.datasource-bean` | 空 | 显式绑定一个 `DataSource` Bean 名，由 Starter 创建专用 MyBatis 会话、Mapper 与事务模板，建表与 relay 也使用该数据源。业务事务必须使用同一数据源 |
| `bus.metrics-prefix` | `bus` | 指标前缀 |
| `bus.schema-update` | `false` | 启动创建缺失的生产端总线表，已有表跳过；随后校验必需列，旧表缺列则启动失败 |
| `bus.payload-mode` | `PAYLOAD` | 单域默认投递模式：`PAYLOAD` 或 `ID` |
| `bus.domain-payload-modes.<domain>` | - | 多域按域覆盖投递模式 |
| `bus.domain-max-message-bytes.<domain>` | 继承 publisher 上限 | 按域设置单条 Kafka 消息上限；通知大载荷与命令小载荷可分别设置。实时写入和 PAYLOAD 回填在推进版本前拒绝超限载荷；上限必须为 KafkaProducer `max.request.size` 留出 16 KiB 请求空间，Broker 的 `message.max.bytes` 仍需同步配置 |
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

消费端 Starter 有两条消费路径，共用订阅、解析、退避重试、位点提交与追平状态：

- **数据同步**：声明 `MirrorDefinition`（默认 `writer=jdbc`），由 starter 按版本幂等写入镜像表。
- **消息通知**：不声明镜像表，只注册 `ChangeHandler`，把变更交给接入方判断后通过自己的渠道发送通知；不要求数据源。
- **先同步再通知**：两者同时注册（`writer=jdbc`），镜像写入成功后再执行 `ChangeHandler`。

## 1. 引入依赖

```xml
<dependency>
    <groupId>io.github.yuan686</groupId>
    <artifactId>data-sync-consumer-spring-boot-starter</artifactId>
    <version>1.0.5</version>
</dependency>
```

引入这一个依赖即可，不需要额外引入其他消费端模块或手工组装消费线程/写入器。写镜像表时接入工程需要提供 `DataSource` 与 JDBC 驱动；某域只注册 `ChangeHandler`、不写镜像表时，该域不要求数据源。不需要 Redis。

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
        # writer: jdbc                        # 默认写镜像表；只注册 ChangeHandler 时自动改为自定义处理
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
- 重建镜像表流程：清空/重建镜像表后，把该域配置 `rebuild: true` 启动。starter 会把消费组位点重置到最早并从头消费，追平后 `caughtUp=true`；随后将 `rebuild` 改回 `false`（否则每次启动都会重放）。重建必须在单实例中执行且 `concurrency=1`；启动校验会拒绝同进程并发重建，但无法阻止多个实例同时以 `rebuild=true` 启动而互相重置位点。重建期间不要对未追平表提供全集查询。
- `DataSyncConsumers` 还提供 `statuses()`、`start(domain)`、`stop(domain)`，支持按域启停（实现 `SmartLifecycle`，容器启动时自动启动）。
- 健康检查：配置 `data-sync.consumer.health-enabled=true` 后注册名为 `dataSync` 的 `CompositeHealthContributor`，追平前为 `DOWN`，追平后为 `UP`（之后写入失败仍保持 `UP`）。不要放进存活检查；就绪检查也挡不住经注册中心的调用，需要拦截的入口请在代码里判断 `SyncStatus.isCaughtUp()`。

## 7. 写入幂等与失败处理

- **按分区并发、按批写入**：每个域默认一个消费线程，可配置 `concurrency` 为同组多个消费者，每个消费者独占分配到的分区。单个消费者 `poll` 一批后整批解析并写入；解析失败（如字段缺失、模式不匹配、域不一致）视为整批失败进入重试路径。
- **同批折叠**：同一批内同一聚合保留 `aggregate_version` 最大的一条；若该条是 `DELETE`，再带上同批最后一条非删除快照：先落快照行，再置删除，避免出现只剩删除标记的空行。
- **版本条件写入**：
  - 更新 SQL 只在 `VALUES(aggregate_version) >= COALESCE(aggregate_version, 0)` 时覆盖业务列、`is_deleted`、`occurred_at`；`aggregate_version` 最后更新（MySQL 从左到右赋值语义）。
  - 删除 SQL 只置 `is_deleted=1`（并更新 `occurred_at`、`aggregate_version`、`synced_time`），不物理删除、不清空业务列；同条件保证旧消息重放不会覆盖新数据。
  - 重复投递、旧消息重放、位点提交失败后的重投都由版本条件跳过，接入方不需要 inbox 去重表。
- **位点提交**：写库事务成功后 `commitSync`；提交失败只告警，重投由版本条件跳过。分区收回时把已写库位点提交一次。
- **失败退避与暂停**：写入失败停在本批、`seek` 回首条并提交位点前重试。`max-attempts`（默认 8，包含首次尝试）决定最多尝试几次，`retry-backoff-max` 只封顶单次等待，不再推导尝试次数。耗尽后暂停该消费者并保留位点，不跳过消息、不写消费端失败表；排查后通过 `DataSyncConsumers.resume(domain)` 从保留位点重试。连续失败达到 `alert-after-failures` 输出错误日志；指标 `.suspended`、`.retries` 与 `.suspensions` 记录这一过程。需要补数据时仍应由生产端发起全量重发。
- **重试等待期间不会调用 `poll`**：启动时校验 `max-attempts` 对应的最坏退避等待之和必须小于 Kafka 的 `max.poll.interval.ms`（默认 300 秒），超限直接拒绝启动，避免合法配置把消费者踢出消费组。业务处理本身和单次数据库阻塞也应控制在该间隔内，预留处理时间；更长的重试不要仅靠加大 `retry-backoff-max`。`concurrency>1` 时不能配置固定的 `group.instance.id`，否则同组静态成员会互相 fence。
- **提交失败 / 线程异常**：消费线程意外异常会记录告警并按退避重建消费者；切换/重新分配位点按 Kafka 语义处理。

## 8. 自定义处理与消息通知（不写镜像表）

数据同步之外，消费端的另一个主场景是**消息通知**。本章的 `ChangeHandler` 是不落镜像表的轻量回调，适合日志、观测、可幂等的本地计算或可接受重复的普通通知：starter 负责订阅、解析、失败退避重试和位点提交，但处理器可能被再次调用，也能直接阻塞消费分区。

**需要框架负责本地防重、事务一致和外部发送重试时，请使用可选模块 [data-sync-notification-spring-boot-starter](data-sync-notification-spring-boot-starter/README.md)。** 它提供类型化通知处理器、按需收件箱/通知意图表和渠道适配器；不需要外部发送的通知只在业务库增加收件箱，不需要消费端去重表的数据同步链路完全不变。

### 8.1 接入方式

默认 `writer=jdbc`：starter 按 `MirrorDefinition` 写镜像表，现有接入方式不变。

某域只想拿到变更后自行判断、回调、发送通知或做其他处理、不落镜像表时，开启该域并注册处理逻辑即可。不必写 `MirrorDefinition`、不必实现 Writer，也不必再配 `writer=custom`。

```java
@Bean
ChangeHandler<ExampleProduct> exampleProductHandler() {
    return ChangeHandler.of(ExampleProduct.PRODUCT, change -> {
        // 自行判断或执行可在本地事务中幂等完成的处理。失败抛异常，starter 会重试，耗尽后暂停分区。
    });
}
```

```yaml
data-sync:
  consumer:
    bootstrap-servers: 127.0.0.1:9092
    domains:
      example-product:
        enabled: true
```

约定：

- 该域没有 `MirrorDefinition` 但注册了 `ChangeHandler` 时，不写镜像表、不执行 `schema-update`，也不要求 `DataSource`。也可显式写 `writer: custom`；此时必须有 `ChangeHandler`。
- 若仍注册了该域 `MirrorDefinition` 且未把 `writer` 设为 `custom`，仍按默认写镜像表；需要只处理不落库时设 `writer: custom`。
- 快照类型取 `ChangeHandler.domain()`。删除标记默认读 payload 的 `isDeleted`（`getIsDeleted()`、字段或 Map 键）；字段名不同时再覆盖 `deleted`。
- `handle` 在消费线程上同步执行。失败必须抛出，由 starter 按现有退避重试；不要吞异常或丢进异步线程后返回。
- 位点提交失败或再均衡后同一批可能再次送达，处理必须幂等。消费线程没有登录上下文，租户用 `change.getTenantId()`。
- `writer=jdbc` 时若也注册了该域 `ChangeHandler`，镜像写入成功后再调用 `handle`，便于落库后判断或回调。处理失败会重试整批，镜像写入靠版本条件保持幂等，但通知仍可能重复，必须自行防重。
- `ConsumeLogCallback` 仍是处理成功后的日志回调，异常会被忽略。业务判断与可失败回调请用 `ChangeHandler`。

### 8.2 消息通知示例

以「新建商品后通知关注用户」为例。`NotificationGateway` 是接入方自己的通知服务，不是 starter 提供的类：

```java
@Bean
ChangeHandler<ExampleProduct> productCreatedNotifier(NotificationGateway gateway) {
    return ChangeHandler.of(ExampleProduct.PRODUCT, change -> {
        // 全量回填是为了补数据，不是新的业务动作；通知场景通常跳过，避免补数触发批量通知。
        if (change.getSource() == ChangeSource.REPUBLISH || change.isDeleted()) {
            return;
        }
        if (change.getOp() != Operation.CREATE) {
            return; // 业务判断：这里只在新商品创建时通知；通知条件由接入方决定
        }
        ExampleProduct product = change.getPayload();
        // 收件人、模板、渠道由接入方决定；sendOnce 必须按幂等键去重，见 8.3。
        gateway.sendOnce("product-created:" + change.getTenantId() + ":" + change.getId()
                + ":" + change.getAggregateVersion(), product);
    });
}
```

`Change` 已带上做通知判断所需的上下文：`getPayload()` 是当前整行快照；`getOp()`、`getSource()`、`isDeleted()`、`isRemoved()` 说明消息性质；`getTenantId()` 是租户（消费线程没有登录上下文）；`getId()`、`getAggregateVersion()`、`getEventId()` 可用于业务标识与幂等键；`getOccurredAt()` 是事件写入时间（近似业务事务提交时间）。

### 8.3 通知场景的幂等、重放与上线注意

- **渠道由接入方负责**：starter 不提供短信、邮件、IM、站内信、App Push 等发送实现，也不负责收件人解析、订阅关系、模板渲染、频控与送达回执。`ChangeHandler` 只是兼容的轻量回调入口；可靠通知请注册 `NotificationHandler` 并通过 `NotificationSender` 适配已有渠道。
- **不要用日志回调发通知**：`ConsumeLogCallback` 是处理成功后的日志回调，异常会被忽略；「总线告警」日志是运维告警。两者都不是业务消息通知入口，发送通知只能用 `ChangeHandler`。
- **快照不是差值**：payload 只有本次变更后的当前整行，不包含旧值，也不包含通知文案。需要判断状态迁移或比较变化前后时，请在业务侧保存旧状态，或在生产端把事件/通知任务建成独立数据域并记录足够信息。
- **直接回调的重复不受框架保护**：`ChangeHandler` 在消费线程执行，失败抛出后会整批重试，失败前已执行或同批内已成功的处理器都可能再次进入。镜像表的版本条件不保护外部发送。需要由框架登记已处理和持久化发送任务的，应改用可靠通知模块的 `NotificationHandler`；不要给任意 `ChangeHandler` 套一个去重表就宣称可靠，因为远程发送成功后、记录状态前仍可能失败。
- **区分实时变更与全量回填**：实时变更是 `source=CHANGE`；全量回填是 `source=REPUBLISH`、`op=SNAPSHOT`，用于补数据，每次回填都会生成新的 `eventId` 并递增 `aggregateVersion`。两者共用 topic 和同一个处理器，所以只做实时通知的处理器应显式跳过 `REPUBLISH`（或 `SNAPSHOT`）；不要指望按 `eventId` 去重来挡住补数。如果确实要用回填补发通知，请单独设计业务幂等，不能复用镜像同步的「按版本去重」。
- **确定通知的起始位置**：兼容消费端起始位置仍为 `earliest`，新建消费组首次启动或 `rebuild=true` 会重放历史消息。通知功能上线前应显式选择起点，例如预置消费组位点，或在可靠通知模块中配置 `auto-offset-reset`（新订阅默认 `latest`）；处理器不能把 `eventId` 去重当作过滤历史通知的机制。
- **耗尽后暂停，不丢位点**：处理失败按 `max-attempts` 重试，耗尽后暂停分区并保留位点，不会提交越过失败消息的位点。排查后调用 `DataSyncConsumers.resume(domain)`；没有消费端死信表或自动跳过。生产端死信只覆盖投递 Kafka 失败，不覆盖通知发送。可靠通知模块会把外部发送放进通知意图表，渠道失败不占住 Kafka 分区，并单独记录可重试、永久失败和结果不明。

## 9. 消息日志回调

本节的「消息日志回调」只用于日志与观测，不是消息通知入口；业务通知请用第 8 节的 `ChangeHandler`。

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

- `onReceived(ConsumedMessage)`：整批解析并处理成功后逐条调用；失败批次未提交前不会回调，代价是成功部分可能在重试后再次写入幂等目标。
- `onBatch(ConsumedBatch)`：`ConsumeLogCallback` 的默认方法，每批处理成功后调用一次；提供 `domain`、`topic`、`count`（本批消息条数）、`ids`（本批已处理消息的聚合主键列表）。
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
| `data-sync.consumer.max-attempts` | `8` | 单条失败记录最多尝试次数（含首次），1~100；耗尽后暂停而非跳过 |
| `data-sync.consumer.retry-backoff-max` | `30s` | 单次等待上限，不得小于 1 秒；不决定尝试次数 |
| `data-sync.consumer.alert-after-failures` | `5` | 连续失败告警阈值 |
| `data-sync.consumer.concurrency` | `1` | 同组 Kafka 消费者数，1~64；每个消费者独占其分区，同一分区仍单线程处理 |
| `data-sync.consumer.health-enabled` | `false` | 是否注册名为 `dataSync` 的健康检查项 |
| `data-sync.consumer.domains.{domain}.enabled` | `false` | 是否开启该域消费 |
| `data-sync.consumer.domains.{domain}.topic` | `bus.v1.{domain}` | 订阅 topic；长度 ≤ 128 |
| `data-sync.consumer.domains.{domain}.group-id` | `{spring.application.name}.{domain}` | 消费组；长度 ≤ 128，不同服务不得共用 |
| `data-sync.consumer.domains.{domain}.writer` | `jdbc` | 有镜像定义时写镜像表。只注册 `ChangeHandler`、不注册镜像定义时自动改为自定义处理。`custom` 明确不写镜像表 |
| `data-sync.consumer.domains.{domain}.table` | 定义里的 `table` | 覆盖镜像表名，可带库名。仅 `writer=jdbc` 生效 |
| `data-sync.consumer.domains.{domain}.data-source` | 主数据源 | 指定数据源 Bean 名。仅 `writer=jdbc` 生效 |
| `data-sync.consumer.domains.{domain}.schema-update` | `true` | 启动建表/补缺列缺索引。仅 `writer=jdbc` 生效 |
| `data-sync.consumer.domains.{domain}.rebuild` | `false` | 重建镜像表后置 true，追平后改回 |
| `data-sync.consumer.domains.{domain}.payload-mode` | `PAYLOAD` | 默认即可。生产端 ID 模式投递的也是完整快照 |
| `data-sync.consumer.domains.{domain}.batch-size` / `.max-attempts` / `.retry-backoff-max` / `.concurrency` | 继承公共项 | 按域覆盖 |
| `data-sync.consumer.domains.{domain}.kafka-properties` | 空 | 在公共映射上覆盖本域配置；消费组、位点提交、起始位置、反序列化器和批大小不可覆盖 |

启动阶段校验：`bootstrap-servers` 非空、`group-id`/`topic` 非空且 ≤ 128、`batch-size` 在 1~1000、`max-attempts` 在 1~100、`concurrency` 在 1~64、`retry-backoff-max >= 1s`；最坏退避等待必须小于 `max.poll.interval.ms`；`rebuild=true` 只能配 `concurrency=1`，多消费者不能共用固定 `group.instance.id`；`writer` 只能是 `jdbc` 或 `custom`；开启的域若既无 `MirrorDefinition` 也无 `ChangeHandler` 则启动失败；`writer=custom` 时必须有该域 `ChangeHandler`；多个同域 `MirrorDefinition` 或 `ChangeHandler` 重复注册、覆盖保留 Kafka 参数都会启动失败。

## 12. 消费端可观测

- 指标前缀 `data-sync.consumer.{domain}`（需要 `MeterRegistry`）：
  - `.lag`：本实例分区未消费条数之和（未知 -1）
  - `.consecutive_failures`：连续写入失败次数
  - `.caught_up`：是否已追平（1/0）
  - `.suspended`：是否因重试耗尽而暂停（1/0）；`.retries`、`.suspensions` 为累计次数
  - `.e2e_latency`：outbox 写入到下游表写入成功的时延（p50/p95/p99）
  - `.messages{source=CHANGE|REPUBLISH}`：写入成功消息计数
- 健康检查项：`data-sync.consumer.health-enabled=true` 时注册 `dataSync`；未追平或已暂停为 DOWN，详情包含 `lag`、`consecutiveFailures`、`suspended`、`lastError`。短暂重试中不改变健康状态。
- 失败日志关键字：「数据同步 {domain}告警」（连续失败、重试耗尽暂停、消费线程异常）、「数据同步 {domain} →」（正常推进信息）。暂停后调用 `DataSyncConsumers.resume(domain)` 才从保留位点恢复。

## 13. 消费端扩展点

### 13.1 扩展点总览

| 扩展点 | 方式 | 是否可替换默认实现 | 说明 |
|---|---|---|---|
| 镜像表结构/列映射 | `MirrorDefinition` Builder | `writer=jdbc`（默认）时每个消费域一个 | 表名、主键、业务列、删除标记、DDL；总线保留列不可映射 |
| 自定义处理 / 消息通知 | `ChangeHandler.of` / `batch` 注册一个 Bean | 不写镜像表时必须提供 | 只写消费逻辑；失败抛异常触发重试；通知的渠道、模板与防重由接入方实现 |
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

默认回调在每批结束后打印条数与消息 ID，单条明细只在 debug 输出。需要接入审计、链路或自定义格式时注册自己的 `ConsumeLogCallback` Bean（完整示例见第 9 节），注意：

- 只实现 `onReceived` 即可，`onBatch` 是接口默认方法；需要批次日志时再覆盖。
- 回调在消费线程执行且多域共享同一个 Bean，必须线程安全、不能阻塞；同一条消息可能因重投再次回调。
- 只打印业务标识，禁止输出 payload 中的 L3/L4 敏感字段；回调异常会被捕获，不影响写入与位点提交。

### 13.5 场景四：不写镜像表，只做自定义处理 / 消息通知

见第 8 节。开启该域并注册 `ChangeHandler` 后，starter 仍负责订阅、解析、退避重试、位点提交与追平，但不写镜像表。它是轻量自定义处理入口，处理器可能重入；可靠通知和外部发送调度使用独立可选模块。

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
- 清理只置 `is_deleted=1`，不物理删除历史行。

## 告警

- 生产端：日志含「总线告警」的 ERROR 日志（积压 lag、死信、重试次数偏高、relay 异常、租约丢失、清理/建批失败等）。
- 消费端：日志含「数据同步 {domain}告警」的 ERROR 日志（连续失败、跳过无法写入的消息、消费线程异常）。
- 建议接入日志关键字告警，并配合 Micrometer 指标（`bus.outbox.lag.seconds`、`bus.outbox.dead`、`data-sync.consumer.{domain}.lag`、`.consecutive_failures`、`.caught_up`）。

---

# 构建与测试

```bash
# 全量编译打包安装（父 POM 使用 Spring Boot 父级，Java 21；显式跳过测试）
mvn clean install "-Dmaven.test.skip=true"

# 编译通过后的独立测试步骤，按测试类运行
mvn -pl data-sync-producer-spring-boot-starter -am test "-Dmaven.test.skip=false" "-Dtest=OutboxWriterTest,RelayWorkerTest" "-Dsurefire.failIfNoSpecifiedTests=false"
mvn -pl data-sync-consumer-spring-boot-starter -am test "-Dmaven.test.skip=false" "-Dtest=ConsumerWorkerTest,CatchUpTrackerTest" "-Dsurefire.failIfNoSpecifiedTests=false"

# 运行示例
mvn -pl data-sync-example/producer -am spring-boot:run
mvn -pl data-sync-example/consumer -am spring-boot:run
```

单元测试使用 JUnit 5 + Mockito + AssertJ。部分测试（如 `JdbcChangeWriterTest`、`ProducerSchemaInitializerMysqlTest`、`NotificationFlowExampleTest`）依赖本机 MySQL，可通过 `DSB_TEST_JDBC_USER` / `DSB_TEST_JDBC_PASSWORD` 设置账号；`ConsumerRetryResumeKafkaExampleTest` 需要本机 Kafka，默认 `127.0.0.1:9092`，可通过系统属性或环境变量 `DSB_TEST_KAFKA_BOOTSTRAP_SERVERS` 覆盖。真实 Kafka 示例每次创建带随机后缀的独立 topic 和消费组，不删除共享测试集群上的 topic。运行前请确认中间件可用。

发布到私有仓库前请确认 `pom.xml` 中的 `groupId`（`io.github.yuan686`）、版本（`1.0.5`）与仓库地址符合发布规范；本项目不依赖任何外部工程坐标（父 POM 为 Spring Boot 官方 parent，发号器与异常内置）。

---

# 示例模块

`data-sync-example` 包含两个可独立运行的 Spring Boot 业务服务示例，不在发布范围内：

- `producer`（端口 9992）：同一进程投递两个域。商品走 PAYLOAD，事务内写完整快照；商品详情走 ID，事务内只登记主键，提交后由 starter 回查完整快照再投递。另提供手动重发与查询进度接口。数据同步接入代码在 `producer/.../bus/`。
- `consumer`（端口 9991）：两个域都直接用消息中的完整快照写镜像。查询接口返回的都是完整业务数据。数据同步接入代码在 `consumer/.../bus/`，镜像表 DDL 在 `consumer/src/main/resources/bus/`。

示例只连本机 MySQL、Redis、Kafka，不依赖任何外部业务工程，不在启动时造演示数据。示例 `application.yml` 使用 `${DB_PASSWORD}`、`${EXAMPLE_AUTH_TOKEN}`、`${EXAMPLE_AUTH_TENANT_ID}` 注入凭据，不存储明文密码；未配置令牌时拒绝所有请求。

## 准备与启动

```bash
# 1. 安装 starter（显式跳过测试）
mvn clean install "-Dmaven.test.skip=true"

# 2. 注入凭据并执行生产端业务表脚本
export DB_PASSWORD='<本机 MySQL 密码>'
export EXAMPLE_AUTH_TOKEN='<自定义联调令牌>'
export EXAMPLE_AUTH_TENANT_ID=1
mysql -uroot -p"$DB_PASSWORD" example_producer < data-sync-example/producer/src/main/resources/ddl/example_product.sql
mysql -uroot -p"$DB_PASSWORD" example_producer < data-sync-example/producer/src/main/resources/ddl/example_product_detail.sql

# 3. 先启动消费者（9991），再启动生产者（9992）
mvn -pl data-sync-example/consumer -am spring-boot:run
mvn -pl data-sync-example/producer -am spring-boot:run
```

消费端示例关闭了手动建表需求：镜像表默认由 starter 按 `schema-update=true` 自动建表补列；若关闭 `schema-update`，自行执行 `data-sync-example/consumer/src/main/resources/bus/` 下对应脚本。

## 接口与联调场景

所有接口均要求 `Authorization: Bearer $EXAMPLE_AUTH_TOKEN`，租户身份从认证上下文取得，请求参数/请求体不接受 `tenantId`。两端响应统一为 `{success, code, message, data, traceId}`，`traceId` 同时写入响应头与日志。

生产端接口：

| 方法与路径 | 说明 |
|---|---|
| `POST /api/v1/products` | 新增商品（CREATE），同事务写业务表并发布 |
| `PUT /api/v1/products/{id}` | 修改商品（UPDATE），校验路径主键与请求主键一致及租户归属 |
| `DELETE /api/v1/products/{id}` | 逻辑删除并发布 DELETE |
| `GET /api/v1/products/{id}` | 查询单个商品 |
| `GET /api/v1/products?pageNo=&pageSize=` | 分页查询商品（pageSize 上限 200） |
| `POST /api/v1/product-details` | 新增商品详情（CREATE），ID 模式同事务只登记主键 |
| `PUT /api/v1/product-details/{id}` | 修改商品详情（UPDATE） |
| `DELETE /api/v1/product-details/{id}` | 逻辑删除详情并发布 DELETE |
| `GET /api/v1/product-details/{id}` | 查询单个详情 |
| `GET /api/v1/product-details?pageNo=&pageSize=` | 分页查询详情（pageSize 上限 200） |
| `POST /api/v1/republish` | 按租户手动建重发批次。`domains` 可一次传入多个域；只传 `domain` 时重发该域；都不传时重发全部已配置域。响应 `data` 为批次列表 |
| `GET /api/v1/republish/{batchId}?domain=` | 查询重发批次进度；省略 `domain` 时在已配置域中查找该批次 |

消费端接口：

| 方法与路径 | 说明 |
|---|---|
| `GET /api/v1/products?pageNo=&pageSize=` | 分页查询当前租户的商品镜像（pageSize 上限 200） |
| `GET /api/v1/product-details?pageNo=&pageSize=` | 分页查询当前租户的商品详情镜像（pageSize 上限 200） |

联调预期：

| 场景 | 接口 | 预期 |
|---|---|---|
| 新增商品 | `POST /api/v1/products` | PAYLOAD：业务表与完整快照同事务写入，relay 投递后消费端镜像表出现该商品 |
| 修改商品 | `PUT /api/v1/products/{id}` | `aggregate_version` 递增，镜像表更新为新快照 |
| 逻辑删除 | `DELETE /api/v1/products/{id}` | 业务表 `is_deleted=1`，镜像表按版本置删除标记且保留名称 |
| 新增详情 | `POST /api/v1/product-details` | ID：outbox 只保存主键；relay 回查完整快照后投递，消费端镜像表出现完整详情 |
| 事务回滚 | 以已存在主键再次 `POST /api/v1/products`（409） | 业务表与 `bus_outbox` 同事务回滚，不产生 Kafka 消息 |
| 手动重发 | `POST /api/v1/republish`、`GET /api/v1/republish/{batchId}` | 可一次为多个域建批，并按 `bus.republish.*` 速率/窗口回填 |
| 查询镜像 | `GET /api/v1/products?pageNo=1&pageSize=20`、`GET /api/v1/product-details?pageNo=1&pageSize=20` | 返回镜像表中的完整商品或详情 |

示例快速调用：

```bash
AUTH="-H Authorization:Bearer:$EXAMPLE_AUTH_TOKEN"

# 新增 1001
curl -X POST http://127.0.0.1:9992/api/v1/products "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":1001,"name":"无线鼠标","price":89.00,"counter":0}'

# 修改 1001
curl -X PUT http://127.0.0.1:9992/api/v1/products/1001 "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":1001,"name":"无线鼠标静音版","price":99.00,"counter":1}'

# 逻辑删除 1001
curl -X DELETE http://127.0.0.1:9992/api/v1/products/1001 "$AUTH"

# 新增详情 2001（ID 投递）
curl -X POST http://127.0.0.1:9992/api/v1/product-details "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":2001,"productId":1001,"title":"无线鼠标详情","content":"静音微动，续航 12 个月。"}'

# 手动重发当前租户的全部已配置域
curl -X POST http://127.0.0.1:9992/api/v1/republish "$AUTH" -H 'Content-Type: application/json' -d '{}'

# 只重发指定域
curl -X POST http://127.0.0.1:9992/api/v1/republish "$AUTH" -H 'Content-Type: application/json' \
  -d '{"domains":["example-product","example-product-detail"]}'

# 分页查询镜像表
curl "http://127.0.0.1:9991/api/v1/products?pageNo=1&pageSize=20" "$AUTH"
curl "http://127.0.0.1:9991/api/v1/product-details?pageNo=1&pageSize=20" "$AUTH"
```

租户身份由认证上下文提供，不接受请求传入；真实业务服务应接入登录认证与数据归属校验。详细服务级接口文档见 `docs/api/`。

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
停在本批按退避重试，位点不前进。`max-attempts` 耗尽或解析持续失败后暂停分区、保留位点并告警，不会跳过失败消息。排查后调用 `DataSyncConsumers.resume(domain)` 重试；镜像表仍由 `aggregate_version` 条件保证重复应用安全。需要补数据时由生产端发起全量重发。

**Q：这个项目只能做数据同步吗？能不能做消息通知？**

能。数据同步使用 `MirrorDefinition` 幂等写镜像表；轻量通知可使用 `ChangeHandler`，由业务自行防重和补偿；需要框架承担事务收件箱和外部发送调度时，引入可选 `data-sync-notification-spring-boot-starter` 注册 `NotificationHandler` 并实现渠道适配器。它仍不是通知中心，不内置渠道、模板和订阅关系。见[可靠通知模块](data-sync-notification-spring-boot-starter/README.md)。

**Q：为什么 `ChangeHandler` 在补数据时被调用了，或者刚上线就发出了大量通知？**

全量回填以 `source=REPUBLISH`、`op=SNAPSHOT` 进入同一个 topic，且每次回填都是新的 `eventId`。普通 `ChangeHandler` 需自行过滤；可靠通知模块默认不把它交给 `NotificationHandler`，只登记为已处理。新可靠性订阅默认从 `latest` 开始，仍应在接入时明确起点。`rebuild` 只用于重建镜像表，不用于通知。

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

- **投递语义**：Kafka 至少一次；镜像依靠版本条件收敛，可靠通知依靠本地事务收件箱避免重复入站。外部发送没有端到端恰好一次的承诺，结果不明时需渠道幂等或人工处置。
- **有序性**：同一聚合版本单调推进，消费端不等待连续版本；旧事件长期失败会影响后续推进，但重同步可恢复状态。可靠通知只对显式排序键串行，不承诺全局顺序，也不保证同键事件跨 Kafka 分区或多实例并发入站时仍保持上游事件顺序。
- **无外部工程依赖**：`groupId=io.github.yuan686`，父 POM 为 Spring Boot 官方 parent，发号器与异常内置。
- **D-08**：追平判断（`caughtUp`/`rebuild`）为本仓库业务特定设计，非业界标准。
- **D-12**：SDK 不定义 HTTP 路径，重发/死信接口由业务服务暴露。
- **仅逻辑清理**：清理只置 `is_deleted=1`，不做物理删除，需要归档时由运维按保留期另行处理。
- **消费端不落消费死信**：数据同步失败暂停并保留 Kafka 位点，状态可用全量重同步修复；补数据走生产端全量重发。可靠通知只在可选模式下按需创建收件箱和通知意图表，没有通用消费失败表或自动跳过。
- **数据同步不新增消费端表**：有 `MirrorDefinition` 时使用 `JdbcChangeWriter`，依靠版本条件幂等。`ChangeHandler` 是兼容的轻量回调，不承担事务收件箱或外部发送补偿。
- **不内置通知渠道**：本项目是数据同步与消息通知共用的 Spring Boot Starter/库，不是独立的通知中心；渠道、收件人、模板和最终送达由接入方负责。
