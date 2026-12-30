---
name: database-access
description: 编写或改写 Mapper XML、SQL XML、JDBC 语句，或新建、调整总线表与镜像表时的做法与示例。
---

# 数据库访问与建表

红线见 `database-access` 规则。新建或调整表时读 [references/table-design.md](references/table-design.md)。

## Mapper XML

- 复用的列清单抽成 `<sql>` 片段，多表查询的字段和条件带表别名。
- 生产端默认模式沿用接入方的 `SqlSessionFactory`，绑定模式使用原生 MyBatis 会话。新增返回实体的查询用显式别名或 `resultMap`，保证两种模式下都能映射。
- 已继承 `BaseMapper` 的 Mapper 可继续用 `LambdaQueryWrapper` / `LambdaUpdateWrapper` 做简单单表操作。
- 批量状态更新用 `CASE id WHEN ...` 一条语句完成。

## SQL XML

```xml
<?xml version="1.0" encoding="UTF-8"?>
<!-- 用途说明；有格式化占位符时写明含义。 -->
<notification-inbox>
    <sql id="claim">
        INSERT INTO bus_notification_inbox (subscriber, domain, event_id) VALUES (?, ?, ?)
    </sql>
</notification-inbox>
```

- `<` 写成 `&lt;`。同一文件内 `id` 唯一。
- 可变长度的 `IN` 用 `SqlTexts.placeholders` 生成占位符片段，空集合单独处理。
- 调用处的参数顺序与 `?` 一一对应，改语句时同步检查调用方。

## 分批

```java
Batches.forEachChunk(Batches.sortedDistinct(ids), BusConstants.CHUNK_SIZE, chunk -> mapper.selectByIds(chunk));
```

空集合不会回调。需要顺序的结果在合并后重新整理。

## 并发写入

- 领取：`WHERE status IN (可领取状态) AND id IN (...)`，写入新的 `claim_token` 和租约。
- 回写：`WHERE status = 处理中 AND claim_token = ?`，影响行数为 0 表示租约已被回收。
- 同键有序领取用 `LEFT JOIN` 反连接排除存在更早未完成记录的行，参考 `OutboxMapper.xml` 的 `selectClaimable`。
- 重写 SQL 前核对结果、索引和调用方，不引入重复行或口径变化。
