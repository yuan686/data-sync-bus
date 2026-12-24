# 生产端总线表

生产库必须有下面 4 张表。本目录只提供 `CREATE TABLE` 脚本，是生产端 DDL 的唯一来源。消费端只需要镜像表，由消费端 starter 按 `MirrorDefinition.ddl` 自动创建。

| 表 | 脚本 | 用途 |
|---|---|---|
| `bus_aggregate_version` | `002-bus-aggregate-version.sql` | 同聚合事务内版本计数；写入前按主键升序锁行 |
| `bus_outbox` | `001-bus-outbox.sql` | 事务内事件与 relay 领取队列；`CREATE TABLE` 已含 `idx_aggregate_open` |
| `bus_dead_letter` | `004-bus-dead-letter.sql` | 不可重试或重试超限事件，保留原 `event_id` |
| `bus_republish_batch` | `005-bus-republish-batch.sql` | 分块回填批次与游标 |

各表均含审计列 `created_by` / `created_time` / `updated_by` / `updated_time` 与逻辑删除列 `is_deleted`，字符集 `utf8mb4`。

## 新库执行顺序

1. `002-bus-aggregate-version.sql`
2. `001-bus-outbox.sql`
3. `004-bus-dead-letter.sql`
4. `005-bus-republish-batch.sql`

两表之间没有外键。版本表被 outbox 写入依赖，所以先建 `002` 再建 `001`。

## 手工执行与自动创建

默认 **`bus.schema-update=false`**：启动不执行 DDL。接入方自行按上面顺序执行本目录脚本（可从 starter jar 的 `META-INF/data-sync/` 取出）。

`bus.schema-update=true` 时，启动只自动创建缺失的上述 4 张表。表已存在则跳过，不对已有表执行 `ALTER`、补列或补索引。打开前确认数据库账号有 DDL 权限。没有 `DataSource` 时启动失败。

`bus.outbox.enabled=true`（只写 outbox）和 `bus.enabled=true`（完整开启）都会装配写入，因此两种开关下 `bus.schema-update` 都生效。

解开 producer-starter jar 可以看到本目录下的 SQL 与本说明。脚本进 jar 不等于启动就会建表。
