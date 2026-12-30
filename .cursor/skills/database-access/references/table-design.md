# 建表细节

红线见 `database-access` 规则。

## 脚本位置

| 表 | 位置 | 登记处 |
| --- | --- | --- |
| 生产端总线表 | `META-INF/data-sync/NNN-bus-*.sql` | `ProducerSchemaInitializer.TABLES` 和同目录 `README.md` |
| 通知端表 | `META-INF/data-sync-notification/NNN-*.sql` | `NotificationSchema` |
| 示例业务表 | `data-sync-example/producer/src/main/resources/ddl/` | 无 |
| 示例镜像表 | `data-sync-example/consumer/src/main/resources/bus/` | `MirrorDefinition` 的 `ddl` |

新增总线表时同步检查 `ProducerSchemaResourcesTest` 等校验脚本的测试。

## 总线表

- 表名以 `bus_` 开头，使用 InnoDB 和 `utf8mb4`，表之间不建外键。
- 沿用所在模块已有的列风格：生产端主键为雪花 `bigint`，实体用 `IdType.INPUT`；通知端主键为自增 `BIGINT UNSIGNED`。
- 公共列沿用 `is_deleted`、`created_by`、`created_time`、`updated_by`、`updated_time`。时间列用 `datetime(3)`。
- 幂等靠唯一键保证，唯一键命名 `uk_*`，普通索引命名 `idx_*`。
- 状态列在注释里列出全部取值。错误摘要列长度不小于 `BusConstants.MAX_ERROR_LENGTH`。
- 生产端实体字段用 `@TableField` 显式映射列名，非数据库字段标 `exist = false`。

## 镜像表

- 必须包含总线维护列：`tenant_id`、`is_deleted`、`occurred_at`、`aggregate_version`、`synced_time`。
- 主键列对应聚合主键。业务列允许 NULL。
- 列和索引各占一行，名称用反引号。
