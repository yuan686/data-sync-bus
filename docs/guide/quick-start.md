# 快速上手与接入实战

本页分两部分：

1. **先跑通仓库示例**（约 10 分钟）：用现成的生产端/消费端示例验证端到端链路。
2. **再接入自己的业务**：分别给出「数据同步」与「消息通知」的完整接入步骤、代码、配置与验证方法。

> 如果不确定该选哪条路径，先看[接入路径决策](#_0-接入路径决策)。各 Starter 的完整配置与机制细节见[生产端 Starter](/guide/producer)、[消费端 Starter](/guide/consumer)、[可靠通知 Starter](/guide/notification)。

## 0. 接入路径决策

![消息通知接入路径](../public/diagrams/quickstart-notification.svg)

| 你的需求 | 生产端 | 消费端 | 需要建的表 |
|---|---|---|---|
| **把业务主数据同步到下游只读副本** | 生产端 Starter（写 outbox + relay） | 声明 `MirrorDefinition`（`writer=jdbc`） | 生产端 4 张总线表 + 消费端镜像表 |
| **业务变更后做自定义处理，可接受重复** | 生产端 Starter | 只注册 `ChangeHandler`（`writer=custom`） | 生产端 4 张总线表；消费端无需总线表 |
| **站内信 / 待办（需要事务防重）** | 生产端 Starter | 可靠通知 Starter：`NotificationHandler` | 生产端 4 张表 + `bus_notification_inbox` + 业务通知表 |
| **短信 / 邮件 / 推送（需要可靠外发）** | 生产端 Starter | `NotificationHandler` + `NotificationSender` | 生产端 4 张表 + `bus_notification_inbox` + `bus_notification_intent` |
| **同一域既要镜像又要通知** | 生产端 Starter | `MirrorDefinition` + 同域 `ChangeHandler` 或独立通知订阅 | 镜像表 + 通知相关表 |

关键原则：

- **生产端是统一的**：所有路径都通过 `ChangePublisher` / `ChangeRecorder` / `BusinessEventPublisher` 在业务事务内写 outbox，事务提交后由 relay 投递到 Kafka。
- **消费端按需选择**：数据同步由 starter 幂等写镜像表；轻量回调由业务自行处理重复；可靠通知由框架提供收件箱与通知意图。
- 生产端与消费端互不依赖，可独立部署；只写 outbox 模式（`bus.outbox.enabled=true`）不需要 Kafka 与 Redis。

---

# 第一部分：运行仓库示例

仓库自带一对可独立运行的示例服务：

- `data-sync-example/consumer`（端口 **9991**）：同时消费两个域并幂等写入镜像表；不连 Redis。
- `data-sync-example/producer`（端口 **9992**）：同一进程投递两个域——`example-product` 使用 `PAYLOAD` 模式，`example-product-detail` 使用 `ID` 模式；并提供手动重发接口。

示例只连本机 MySQL、Redis、Kafka，不在启动时造演示数据，也不依赖任何外部业务工程。

## 1. 环境准备

| 组件 | 版本 / 地址 | 说明 |
|---|---|---|
| JDK | 21 | 父 POM 使用 `--release 21` |
| Maven | 3.9+ | 构建与启动示例 |
| MySQL | 8.x，`127.0.0.1:3306` | 示例库 `example_producer`、`example_consumer` 由 JDBC URL 的 `createDatabaseIfNotExist=true` 自动创建 |
| Redis | `127.0.0.1:6379` | 仅生产端完整模式需要（分片锁与广播唤醒） |
| Kafka | `127.0.0.1:9092` | 生产端投递与消费端订阅 |

确认中间件已启动后再继续。示例的生产端配置了 `bus.schema-update=true`，启动时会自动创建缺失的总线表；消费端默认 `schema-update=true`，会按 `MirrorDefinition.ddl` 自动创建镜像表。

## 2. 安装 Starter 到本地仓库

```bash
mvn clean install "-Dmaven.test.skip=true"
```

> PowerShell 中请保留 `"-Dmaven.test.skip=true"` 的引号，避免参数被拆分。

## 3. 注入环境变量

示例 `application.yml` 通过环境变量注入凭据，仓库中不保存明文密码与令牌：

| 环境变量 | 用途 | 必填 |
|---|---|---|
| `DB_PASSWORD` | MySQL 密码 | 是 |
| `DB_USERNAME` | MySQL 账号，默认 `root` | 否 |
| `EXAMPLE_AUTH_TOKEN` | 示例 Bearer 令牌；未配置时示例服务拒绝所有请求 | 是 |
| `EXAMPLE_AUTH_TENANT_ID` | 令牌对应的租户 ID | 是 |

**Bash：**

```bash
export DB_PASSWORD='<本机 MySQL 密码>'
export EXAMPLE_AUTH_TOKEN='<自定义联调令牌>'
export EXAMPLE_AUTH_TENANT_ID=1
```

**PowerShell：**

```powershell
$env:DB_PASSWORD = '<本机 MySQL 密码>'
$env:EXAMPLE_AUTH_TOKEN = '<自定义联调令牌>'
$env:EXAMPLE_AUTH_TENANT_ID = '1'
```

## 4. 创建示例业务表

示例业务表脚本位于 `data-sync-example/producer/src/main/resources/ddl/`，不会自动创建：

```bash
mysql -uroot -p"$DB_PASSWORD" example_producer < data-sync-example/producer/src/main/resources/ddl/example_product.sql
mysql -uroot -p"$DB_PASSWORD" example_producer < data-sync-example/producer/src/main/resources/ddl/example_product_detail.sql
```

## 5. 启动服务

先在**终端 1**启动消费者，再在**终端 2**启动生产者（消费者发现 topic 尚未创建时会周期打印「topic 尚未就绪，等待创建」，不算失败）：

```bash
# 终端 1：消费者，端口 9991
mvn -pl data-sync-example/consumer -am spring-boot:run

# 终端 2：生产者，端口 9992
mvn -pl data-sync-example/producer -am spring-boot:run
```

也可以先打包后运行可执行 jar（示例模块生成了 `-exec.jar`）：

```bash
mvn -pl data-sync-example/producer,data-sync-example/consumer -am package "-Dmaven.test.skip=true"
java -jar data-sync-example/consumer/target/data-sync-example-consumer-1.0.8-exec.jar
java -jar data-sync-example/producer/target/data-sync-example-producer-1.0.8-exec.jar
```

## 6. 调用接口联调

所有示例接口都要求 `Authorization: Bearer $EXAMPLE_AUTH_TOKEN`，租户身份由服务端从认证上下文解析，不接受请求参数或请求体中的 `tenantId`。响应统一为 `{success, code, message, data, traceId}`，`traceId` 同时写入响应头与日志。

```bash
AUTH="-H Authorization:Bearer:$EXAMPLE_AUTH_TOKEN"

# 新增商品（PAYLOAD：业务表与完整快照同事务写入 outbox）
curl -X POST http://127.0.0.1:9992/api/v1/products "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":1001,"name":"无线鼠标","price":89.00,"counter":0}'

# 修改商品（aggregate_version 递增，镜像更新）
curl -X PUT http://127.0.0.1:9992/api/v1/products/1001 "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":1001,"name":"无线鼠标静音版","price":99.00,"counter":1}'

# 新增商品详情（ID：outbox 只登记主键，relay 回查完整快照后投递）
curl -X POST http://127.0.0.1:9992/api/v1/product-details "$AUTH" -H 'Content-Type: application/json' \
  -d '{"id":2001,"productId":1001,"title":"无线鼠标详情","content":"静音微动，续航 12 个月。"}'

# 逻辑删除商品（删除事件 payload 为空对象；镜像保留业务列，is_deleted 置 1）
curl -X DELETE http://127.0.0.1:9992/api/v1/products/1001 "$AUTH"

# 手动重发：不传 domain/domains 时重发当前租户的全部已配置域
curl -X POST http://127.0.0.1:9992/api/v1/republish "$AUTH" -H 'Content-Type: application/json' -d '{}'

# 只重发指定域
curl -X POST http://127.0.0.1:9992/api/v1/republish "$AUTH" -H 'Content-Type: application/json' \
  -d '{"domains":["example-product","example-product-detail"]}'

# 查询重发批次进度
curl "http://127.0.0.1:9992/api/v1/republish/<batchId>?domain=example-product" "$AUTH"

# 分页查询消费端镜像表
curl "http://127.0.0.1:9991/api/v1/products?pageNo=1&pageSize=20" "$AUTH"
curl "http://127.0.0.1:9991/api/v1/product-details?pageNo=1&pageSize=20" "$AUTH"
```

预期结果：

| 场景 | 预期 |
|---|---|
| 新增 / 修改商品 | `bus_outbox` 出现记录并投递成功（`status=1`、`is_deleted=1`）；消费端 `mirror_example_product` 出现 / 更新为最新快照 |
| 逻辑删除商品 | 业务表 `is_deleted=1`；镜像表按版本置 `is_deleted=1` 且保留名称等业务列 |
| 新增 / 修改详情 | outbox 投递前 `payload_json={}`、`schema_version=3`；relay 回查后 Kafka 与镜像表都是完整详情 |
| 事务回滚 | 以已存在主键再次 `POST /api/v1/products` 返回 `409`；业务表与 `bus_outbox` 同事务回滚，不产生 Kafka 消息 |
| 手动重发 | 批次状态随 `bus.republish.*` 速率、窗口与背压推进；进度可见 `written_count` |

## 7. 验证数据

```sql
-- 生产端：已投递事件（两种模式投递到 Kafka 的都是完整快照；详情域在 relay 回查前 payload_json 为 {}）
SELECT domain, aggregate_id, aggregate_version, op, source, schema_version, payload_json, status, is_deleted
FROM example_producer.bus_outbox ORDER BY id;

-- 生产端：聚合版本计数
SELECT domain, aggregate_id, version FROM example_producer.bus_aggregate_version ORDER BY domain, aggregate_id;

-- 生产端：手动重发批次
SELECT id, domain, trigger_type, status, total_count, written_count, fail_count, night_only
FROM example_producer.bus_republish_batch ORDER BY id;

-- 消费端：镜像表（两种投递模式最终都是完整业务列）
SELECT product_id, product_name, price, is_deleted, aggregate_version, synced_time
FROM example_consumer.mirror_example_product ORDER BY product_id;

SELECT detail_id, product_id, title, content, is_deleted, aggregate_version, synced_time
FROM example_consumer.mirror_example_product_detail ORDER BY detail_id;
```

如果安装并启动 Kafka 时启用了自动建 topic，也可以用 `kafka-console-consumer.sh --topic bus.v1.example-product --from-beginning --property print.key=true --property key.separator=:` 查看消息体（key 为 `aggregateId`）。

---

# 第二部分：接入自己的业务

## 8. 数据同步功能接入

![数据同步接入流程](../public/diagrams/quickstart-data-sync.svg)

目标：业务服务写主表并登记变更，下游服务自动把整行快照同步到镜像表。下面按生产端 → 消费端的顺序给出最小可用接入代码。

### 8.1 引入依赖

生产端服务：

```xml
<dependency>
    <groupId>io.github.yuan686</groupId>
    <artifactId>data-sync-producer-spring-boot-starter</artifactId>
    <version>1.0.8</version>
</dependency>
<!-- 以及业务所需的数据源、MyBatis / MyBatis-Plus、MySQL 驱动 -->
```

消费端服务：

```xml
<dependency>
    <groupId>io.github.yuan686</groupId>
    <artifactId>data-sync-consumer-spring-boot-starter</artifactId>
    <version>1.0.8</version>
</dependency>
<!-- 写镜像表需要 spring-boot-starter-jdbc 与 MySQL 驱动；不需要 Redis -->
```

建议把「共享契约模块」单独建一个 Maven 模块（如 `xxx-contract`），同时被生产端和消费端依赖，存放 `DomainKey<P>` 与快照类 `P`，保证两端字段完全一致。

### 8.2 定义数据域与快照类（两端共用）

```java
package com.example.contract.product;

import com.datasync.common.domain.DomainKey;
import lombok.Data;
import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
public class ProductSnapshot {
    /** 域名须与 bus.domain 及消费端 domains.<domain> 一致，默认 topic 为 bus.v1.product */
    public static final DomainKey<ProductSnapshot> PRODUCT =
            DomainKey.of("product", ProductSnapshot.class);

    private Long id;
    private Long tenantId;
    private String name;
    private BigDecimal price;
    private Integer isDeleted;   // 逻辑删除标记（0/1）
    private LocalDateTime changedAt;
}
```

规则：

- 域名只允许字母、数字、下划线、中划线，最长 32 位；不要用 ORM 实体直接当快照类，避免把框架注解与懒加载字段带进消息。
- 快照字段即 Kafka 消息的载荷；新增字段应可选或有默认值，保持向后兼容。
- 删除事件（`Operation.DELETE`）载荷为空对象，消费端靠 `Change.isDeleted()` 与业务列保留策略处理。

### 8.3 生产端：提供 `DataDomain`（回填与回查快照）

完整模式（`bus.enabled=true`）下每个开启投递的域必须有一个 `DataDomain` Bean。租户级数据推荐继承 `TenantDataDomain`，Mapper 继承 `TenantSnapshotReader`：

```java
@Component
class ProductDomain extends TenantDataDomain<ProductSnapshot> {
    ProductDomain(ProductMapper mapper) {
        super(ProductSnapshot.PRODUCT, mapper, ProductSnapshot::getId);
    }
}

public interface ProductMapper extends TenantSnapshotReader<ProductSnapshot> {
    // 继承四条查询：selectSnapshots、selectNextTenant、selectIdPage、countRows
}
```

Mapper XML 的四条查询要求：

| 查询 | 要求 |
|---|---|
| `selectSnapshots(ids)` | 按主键读**当前整行**，**必须能读到已逻辑删除的行**（不要加 `is_deleted=0`）；`ids` 已由 starter 按 500 分批 |
| `selectNextTenant(afterTenantId)` | 返回大于 `afterTenantId` 的最小租户，空表示结束 |
| `selectIdPage(tenantId, afterId, limit)` | 范围内按主键升序返回一页主键 |
| `countRows(tenantId)` | 估算行数，仅用于进度展示 |

回填线程没有登录上下文；若启用了 MyBatis-Plus 租户插件，Mapper 需标注 `@InterceptorIgnore(tenantLine = "true")`。四条查询必须**同数据源、只读、无远程调用**。

### 8.4 生产端：在业务事务内发布变更

```java
@Service
public class ProductService {
    private final ProductMapper mapper;
    private final ChangePublisher publisher;

    public ProductService(ProductMapper mapper, ChangePublisher publisher) {
        this.mapper = mapper;
        this.publisher = publisher;
    }

    @Transactional(rollbackFor = Exception.class)
    public void create(ProductSnapshot product) {
        mapper.insertProduct(product);                     // 1. 写业务表（同一事务）
        publisher.publish(ProductSnapshot.PRODUCT,         // 2. 登记 CREATE 变更
                product.getTenantId(), List.of(product.getId()), Operation.CREATE);
    }

    @Transactional(rollbackFor = Exception.class)
    public void update(Long tenantId, long id) {
        mapper.updateProduct(tenantId, id);
        publisher.publish(ProductSnapshot.PRODUCT, tenantId, List.of(id), Operation.UPDATE);
    }

    @Transactional(rollbackFor = Exception.class)
    public void delete(Long tenantId, long id) {
        mapper.logicalDelete(tenantId, id);
        publisher.delete(ProductSnapshot.PRODUCT, tenantId, List.of(id)); // 等价 DELETE
    }
}
```

- **必须**在真实 `@Transactional` 事务内调用；`beforeCommit` 才锁版本并写 `bus_outbox`，`afterCommit` 才唤醒 relay。事务回滚时业务表与 outbox 一起回滚。
- 已有现成快照时，可用 `ChangeRecorder.record(tenantId, id, op, snapshot)` 直接传入，避免再次回查。
- 要发布**非整行**的业务事件，用 `BusinessEventPublisher.publish(domain, tenantId, eventKey, event)`，无需 `DataDomain` 快照回查。

### 8.5 生产端：配置

```yaml
spring:
  application:
    name: product-service
  datasource:
    url: jdbc:mysql://127.0.0.1:3306/product_db?useSSL=false&allowPublicKeyRetrieval=true
    username: ${DB_USERNAME:root}
    password: ${DB_PASSWORD}
  data:
    redis:
      host: 127.0.0.1      # relay 分片锁与广播唤醒；只写 outbox 模式可不配
      port: 6379

bus:
  enabled: true           # 完整模式（写入 + relay + 回填 + 清理 + 监控）
  schema-update: false    # 生产建议 false，由 DBA 执行 META-INF/data-sync/ 脚本建表
  domain: product         # 单域用 domain；多域改用 domains 列表
  payload-mode: PAYLOAD   # 或 ID：事务内只记主键，提交后由 relay 回查完整快照
  kafka:
    bootstrap-servers: 127.0.0.1:9092
```

生产环境建表脚本从 starter jar 的 `META-INF/data-sync/` 提取，按依赖顺序执行（`002 → 001 → 004 → 005`）；详细表结构与字段说明见[生产端 Starter](/guide/producer)。

### 8.6 消费端：声明镜像表（`MirrorDefinition`）

```java
@Configuration
public class ProductMirrorConfiguration {

    @Bean
    MirrorDefinition<ProductSnapshot> productMirror() {
        return MirrorDefinition.of(ProductSnapshot.PRODUCT)
                .table("mirror_product")                    // 镜像表名
                .key("product_id")                          // 主键列（不要再映射到 column）
                .column("product_name", ProductSnapshot::getName)
                .column("price", ProductSnapshot::getPrice)
                .column("is_deleted", ProductSnapshot::getIsDeleted)
                .column("changed_at", ProductSnapshot::getChangedAt)
                .deleted(ProductSnapshot::getIsDeleted)     // 逻辑删除标记读取方式
                .ddl("bus/mirror_product.sql")              // 建表/补列脚本
                .build();
    }
}
```

镜像表 DDL（`bus/mirror_product.sql`）**必须包含总线维护列**，可按每行一条、反引号包裹，便于 starter 解析补列与索引：

```sql
CREATE TABLE IF NOT EXISTS `mirror_product` (
  `product_id` bigint NOT NULL COMMENT '业务主键',
  `tenant_id` bigint NOT NULL COMMENT '租户ID',
  `product_name` varchar(128) DEFAULT NULL,
  `price` decimal(10,2) DEFAULT NULL,
  `is_deleted` tinyint(1) NOT NULL DEFAULT 0 COMMENT '逻辑删除',
  `changed_at` datetime(3) DEFAULT NULL,
  `occurred_at` datetime(3) DEFAULT NULL COMMENT '事件时间',
  `aggregate_version` bigint DEFAULT NULL COMMENT '仅当消息版本不小于已存版本时覆盖',
  `synced_time` datetime(3) DEFAULT NULL COMMENT '同步时间',
  `created_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  `updated_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  PRIMARY KEY (`product_id`),
  KEY `idx_tenant` (`tenant_id`, `is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

- `tenant_id`、`is_deleted`、`occurred_at`、`aggregate_version`、`synced_time` 由 starter 写入，`MirrorDefinition` 中**不要映射**它们（除 `.deleted(...)` 指定业务删除标记）。
- `is_deleted`、`occurred_at`、`created_time`、`updated_time` 不可直接作为业务列映射；业务自身已有逻辑删除标记时通过 `.deleted(...)` 告诉 starter 如何读取。
- 写入使用 `INSERT ... ON DUPLICATE KEY UPDATE` + `VALUES(aggregate_version) >= COALESCE(aggregate_version,0)` 条件，旧版本不会覆盖新版本；同批多次变更按聚合折叠为最新一条。

### 8.7 消费端：配置并启动

```yaml
spring:
  application:
    name: product-mirror-service
  datasource:
    url: jdbc:mysql://127.0.0.1:3306/mirror_db?useSSL=false&allowPublicKeyRetrieval=true
    username: ${DB_USERNAME:root}
    password: ${DB_PASSWORD}

data-sync:
  consumer:
    bootstrap-servers: 127.0.0.1:9092
    health-enabled: true           # 可选：注册名为 dataSync 的健康检查
    domains:
      product:
        enabled: true              # 只有 enabled=true 的域才启动消费线程
        topic: bus.v1.product      # 默认 bus.v1.{domain}
        group-id: product-mirror-service.product  # 默认 {app}.{domain}，各服务不可共用
        schema-update: false       # 生产建议 false，由 DBA 执行 mirror DDL
```

> 域名含下划线时，YAML 键需写成 `"[my_domain]"`。多实例同时启动时，镜像表 DDL 自动建表可能产生并发竞争，生产环境建议关闭 `schema-update` 并预建表。

### 8.8 验证与追平

```sql
-- 生产端：确认事件已投递
SELECT domain, aggregate_id, aggregate_version, op, status, payload_json
FROM product_db.bus_outbox WHERE domain = 'product' ORDER BY id DESC LIMIT 10;

-- 消费端：确认镜像已写入
SELECT product_id, product_name, price, is_deleted, aggregate_version, synced_time
FROM mirror_db.mirror_product ORDER BY product_id;
```

代码中判断追平与恢复暂停：

```java
@Autowired DataSyncConsumers consumers;

SyncStatus status = consumers.status("product");
boolean ready = status.isCaughtUp();     // 可用于业务入口拦截
consumers.resume("product");             // 失败暂停、修复根因后恢复
```

历史数据补数：调用 `DomainRegistry.republishService("product").createManual(tenantId, request)` 建回填批次，按需配置 `bus.republish.rate-per-second`、`window-start/end`、`backpressure`；完整接口见[生产端 Starter 回填章节](/guide/producer)。

### 8.9 数据同步接入检查清单

- [ ] 两端 `DomainKey` 名称相同、快照字段一致；`bus.domain` / `domains.<domain>` 与之一致
- [ ] 业务写方法与 `publisher.publish(...)` 在同一个 `@Transactional` 中
- [ ] `ProductMapper.selectSnapshots` 能读到逻辑删除行；无远程调用；租户插件已忽略
- [ ] 生产端 4 张总线表、消费端镜像表（含总线维护列）已预建或允许自动建表
- [ ] Kafka topic 可达、消费组唯一；生产端分片数上线后不再变更
- [ ] `bus.publisher.worker-id` 多实例唯一；`lease-ms ≥ delivery.timeout.ms + 5000`

---

## 9. 消息通知功能接入

业务变更后发通知有两种方式，按可靠性要求选择：

- **路径 A：轻量 `ChangeHandler`**——只依赖消费端 Starter，无本地去重表，回调可能重复执行，适合可幂等重算、日志或可接受重复的轻量通知。
- **路径 B：可靠通知 Starter**——增加收件箱（和可选通知意图表），保证已提交事件不再重复进入处理器，并把外部渠道发送从业务事务中剥离，支持重试、租约、结果分类与人工处置。

无论哪条路径，**生产端接入完全相同**（第 8.2 ~ 8.5 节），因为通知消费的仍是同一个 `bus.v1.{domain}` topic。

### 9.1 路径 A：`ChangeHandler` 轻量回调

适合：可接受重复、或业务自行保证幂等的简单处理。

**1）引入依赖**：只需 `data-sync-consumer-spring-boot-starter`（无需通知模块、无需数据源）。

**2）注册处理器**：

```java
@Configuration
public class ProductNoticeHandlerConfiguration {

    @Bean
    ChangeHandler<ProductSnapshot> productNotice() {
        return ChangeHandler.of(ProductSnapshot.PRODUCT, change -> {
            if (change.getSource() == ChangeSource.REPUBLISH
                    || change.getOp() == Operation.SNAPSHOT) {
                return; // 全量回填默认不触发通知
            }
            if (change.getOp() == Operation.CREATE) {
                // 示例：写日志或做幂等重算；不要在此同步调用短信/推送渠道
                log.info("新商品：{} / {}", change.getEventId(), change.getPayload().getName());
            }
        });
    }
}
```

**3）配置**（不声明 `MirrorDefinition`，starter 自动走 `writer=custom`）：

```yaml
data-sync:
  consumer:
    bootstrap-servers: 127.0.0.1:9092
    domains:
      product:
        enabled: true
        group-id: product-light-notice-service.product   # 与镜像同步组隔离
        writer: custom
```

**4）边界与注意**：

- 没有本地收件箱：事务失败、位点提交失败、rebalance 都会让同一事件再次调用处理器，**业务必须自行保证幂等**。
- 不支持外部发送的可靠重试：处理器里同步调用远程渠道，失败会占住分区并整批重试，可能重复发送。
- 重试耗尽会暂停分区而非跳过，需通过 `DataSyncConsumers.resume(domain)` 恢复。
- 需要本地防重或外部发送重试时，改用路径 B。

### 9.2 路径 B：可靠通知 Starter（站内通知）

适合：站内信、待办等「直接写自己业务通知表」的场景，只需收件箱表。

**1）引入依赖**：

```xml
<dependency>
    <groupId>io.github.yuan686</groupId>
    <artifactId>data-sync-notification-spring-boot-starter</artifactId>
    <version>1.0.8</version>
</dependency>
```

**2）建表**：执行 `META-INF/data-sync-notification/001-inbox.sql` 创建 `bus_notification_inbox`。生产建议 `schema-update=false` 并预建表。

**3）注册 `NotificationHandler`**：

```java
@Bean
NotificationHandler<ProductSnapshot> productInboxNotice(JdbcTemplate jdbc) {
    return NotificationHandler.of(
            NotificationSubscription.of("product-inbox-notice", ProductSnapshot.PRODUCT),
            (change, actions) -> {
                if (change.getOp() != Operation.CREATE) {
                    return;
                }
                // 与通知模块使用同一个 DataSource，才能加入框架事务
                jdbc.update("INSERT INTO app_notice (event_id, title) VALUES (?, ?)",
                        change.getEventId(), change.getPayload().getName());
            });
}
```

**4）配置**：

```yaml
data-sync:
  notification:
    bootstrap-servers: 127.0.0.1:9092  # 为空时沿用 data-sync.consumer.bootstrap-servers
    data-source: businessDataSource     # 多数据源时必须指定
    schema-update: false
    include-backfill: false             # 默认跳过 REPUBLISH / SNAPSHOT，避免回填群发
    subscriptions:
      product-inbox-notice:
        enabled: true
        auto-offset-reset: latest       # 新订阅默认 latest，避免首次上线群发历史
```

**5）机制与验证**：

- 框架为每个事件单独开启事务：先 `INSERT bus_notification_inbox(subscriber, domain, event_id)` 占用唯一键，再调用处理器；提交成功后才 `commitSync` Kafka 位点。
- 事务失败时业务写入与收件箱一起回滚；已提交的事件不会再次进入处理器（重复投递、位点提交失败、重启都由收件箱挡住）。
- 查询 `bus_notification_inbox` 与自己的 `app_notice` 表验证；订阅状态通过 `NotificationRuntime.consumerStatuses()` 查看，入站暂停修复后调用 `NotificationRuntime.resumeConsumer("product-inbox-notice")`。
- **不要**在处理器里调用短信/推送等远程服务；外部发送请使用下一节。

### 9.3 路径 B：可靠通知 Starter（外部短信 / 邮件 / 推送）

适合：短信、邮件、App Push 等外部渠道，需要重试与结果归属。

**1）额外建表**：执行 `META-INF/data-sync-notification/002-intent.sql` 创建 `bus_notification_intent`。只有注册了 `NotificationSender` 且 `dispatch.enabled=true` 时才需要。

**2）处理器只登记动作，不发送**：

```java
@Bean
NotificationHandler<ProductSnapshot> productSms(NoticeTemplates templates) {
    return NotificationHandler.of(
            NotificationSubscription.of("product-sms", ProductSnapshot.PRODUCT),
            (change, actions) -> {
                if (change.getOp() != Operation.CREATE) {
                    return;
                }
                // 返回稳定意图 ID，可随同一事务的业务记录保存用于查询/人工处置
                String intentId = actions.enqueue(new NotificationAction(
                        "owner-sms",                                       // 事件内唯一 key
                        "sms",                                             // 渠道名
                        "recipient:" + change.getPayload().getTenantId(),  // orderingKey，可空
                        templates.productCreated(change.getPayload())));
            });
}
```

- 一个事件可登记多个动作；`key` 同一事件内唯一，重复会回滚事务。
- `orderingKey` 非空时，同一订阅、渠道与键的意图按提交顺序串行执行，前序失败或结果不明会阻塞后序直到人工处置；不同键互不阻塞。它不重排跨 Kafka 分区的上游事件。

**3）实现渠道适配器**：

```java
@Bean
NotificationSender smsSender(SmsClient client) {
    return new NotificationSender() {
        @Override public String channel() { return "sms"; }
        @Override public boolean supportsIdempotentRetry() { return client.acceptsIdempotencyKey(); }

        @Override
        public DeliveryResult send(NotificationTask task) {
            try {
                String receipt = client.send(task.intentId(), task.payloadJson()); // intentId 作幂等键
                return DeliveryResult.delivered(receipt);
            } catch (RejectedBeforeSend e) {
                return DeliveryResult.retryable(e.getMessage());   // 明确未发送
            } catch (InvalidContent e) {
                return DeliveryResult.permanent(e.getMessage());   // 确定性拒绝
            } catch (RuntimeException e) {
                return DeliveryResult.unknown("渠道响应不明：" + e.getMessage());
            }
        }
    };
}
```

结果分类决定框架行为：

| `DeliveryResult` | 含义 | 框架行为 |
|---|---|---|
| `delivered(receipt)` | 渠道明确受理 | 意图置 `SENT`，记录回执 |
| `retryable(reason)` | 明确未发送且可重试 | `RETRY_WAIT`，退避重试至上限后 `FAILED` |
| `permanent(reason)` | 确定性业务拒绝 | `FAILED`，等待人工处置 |
| `unknown(reason)` / 抛异常 | 结果无法判断 | 幂等渠道重试至上限后保留 `UNKNOWN`；非幂等渠道保留 `UNKNOWN`，**不自动重发** |

**4）配置执行器**：

```yaml
data-sync:
  notification:
    bootstrap-servers: 127.0.0.1:9092
    data-source: businessDataSource
    schema-update: false
    subscriptions:
      product-sms:
        enabled: true
        auto-offset-reset: latest
    dispatch:
      enabled: true
      threads: 2
      lease: 2m              # 必须大于一次渠道调用的最长耗时
      max-attempts: 8
      retry-base-delay: 3s
      retry-max-delay: 5m
```

**5）状态查询与人工处置**：

```java
@Autowired NotificationRuntime runtime;

// 外发启用时才有值；仅站内通知时为 null
NotificationService notifications = runtime.notifications();
String status = notifications.status(intentId);   // PENDING / SENDING / RETRY_WAIT / SENT / FAILED / UNKNOWN / CANCELLED / RESOLVED
notifications.resolve(intentId);                  // 人工确认已处理，释放同 orderingKey 后序（不发送消息）
notifications.cancel(intentId);                   // 取消未发送意图（不发送消息）
```

请将其挂在自己的鉴权、租户校验与审计接口后，不要无鉴权暴露。要让用户再收到一条通知，应生成新的动作/意图，而不是重置旧意图。完整的意图状态机与故障处置见[可靠通知 Starter](/guide/notification)与[部署与运维](/guide/operations)。

### 9.4 消息通知接入检查清单

- [ ] 已明确选择路径 A（`ChangeHandler`）或路径 B（可靠通知 Starter），避免两条链路同时发通知
- [ ] 路径 B 的订阅名保持稳定，升级与换实例不改名；新订阅 `auto-offset-reset=latest`
- [ ] `NotificationHandler` 内没有远程渠道调用；业务写入与模块使用同一 `DataSource`
- [ ] 按接入方式执行 `001-inbox.sql`；有外部发送时再执行 `002-intent.sql`
- [ ] `NotificationSender.channel()` 与 `NotificationAction.channel` 一致；`supportsIdempotentRetry()` 与渠道真实幂等能力一致
- [ ] `dispatch.lease` 大于渠道调用超时；`NotificationService` 已在鉴权边界后暴露
- [ ] 已制定收件箱保留期（覆盖 Kafka 保留与位点重置范围）和通知意图表清理/脱敏策略

---

# 第三部分：测试与排障

## 10. 运行测试

单元测试使用 JUnit 5 + Mockito + AssertJ；部分测试依赖本机 MySQL，`ConsumerRetryResumeKafkaExampleTest` 需要本机 Kafka。

```bash
# 运行某个模块的测试（按测试类）
mvn -pl data-sync-producer-spring-boot-starter -am test "-Dmaven.test.skip=false" \
  "-Dtest=OutboxWriterTest,RelayWorkerTest" "-Dsurefire.failIfNoSpecifiedTests=false"

mvn -pl data-sync-consumer-spring-boot-starter -am test "-Dmaven.test.skip=false" \
  "-Dtest=ConsumerWorkerTest,CatchUpTrackerTest" "-Dsurefire.failIfNoSpecifiedTests=false"
```

- 依赖 MySQL 的测试（如 `JdbcChangeWriterTest`、`ProducerSchemaInitializerMysqlTest`、`NotificationFlowExampleTest`）通过 `DSB_TEST_JDBC_USER` / `DSB_TEST_JDBC_PASSWORD` 设置账号，默认连接本机 MySQL。
- Kafka 测试默认连接 `127.0.0.1:9092`，可通过系统属性或环境变量 `DSB_TEST_KAFKA_BOOTSTRAP_SERVERS` 覆盖；每次创建带随机后缀的独立 topic 与消费组，不删除共享集群上的 topic。
- 更多构建与测试说明见[构建、测试与贡献](/guide/contributing)。

## 11. 常见启动问题

| 现象 | 原因与处理 |
|---|---|
| 启动生产者报「开启 relay 必须提供 RedissonClient，或配置 spring.data.redis」 | 完整模式需要 Redis；确认 `spring.data.redis.host/port` 可连，或自行提供 `RedissonClient` Bean；或改为只写 outbox 模式 `bus.outbox.enabled=true` |
| 启动报 `bus.domain 与 bus.domains 不能同时配置` / `必须配置 bus.domain 或 bus.domains` | 开启任一模式后必须二选一配置；多域用 `bus.domains` |
| 启动报 `lease-ms ... 必须不小于 delivery.timeout.ms ... + 5000` | 调大 `bus.publisher.lease-ms` 或保持 Kafka `delivery.timeout.ms` 默认 30000；同时满足 `renew-interval-ms < renew-stale-ms < lease-ms` |
| 启动报 `数据域 xxx 没有对应的 DataDomain` | 完整模式下 `bus.domain(s)` 中每个域都要有一个 `DataDomain`（或 `TenantDataDomain` 子类）Bean，且 `domain()` 返回值与配置一致 |
| 消费端日志提示「topic 尚未就绪，等待创建」 | 正常等待，先启动生产者创建 topic 即可；确认两端域名、topic 名称一致且 Kafka 可连 |
| 镜像表缺列或建表失败 | 检查 `MirrorDefinition.ddl` 是否每行一条、列与索引用反引号包裹；总线维护列是否齐全 |
| 通知模块没有启动消费 | 必须注册至少一个 `NotificationHandler` Bean；检查 `data-sync.notification.enabled` 与订阅名匹配 |
| 通知未外发 | 检查是否注册 `NotificationSender` 且 `dispatch.enabled=true`、意图表是否存在、同 `orderingKey` 前序是否被阻塞 |
| 示例接口返回 401 | 未设置或填错 `EXAMPLE_AUTH_TOKEN`，请重新注入环境变量并重启服务 |
| 示例报数据库连接失败 | 检查 `DB_PASSWORD` / `DB_USERNAME` 与 MySQL 是否在 3306 端口可用 |

更多排查见[常见问题 FAQ](/guide/faq)与[部署与运维](/guide/operations)。
