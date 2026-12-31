-- 作者：yuan686
-- ============================================================================
-- bus_outbox：事务内登记事件 + 轮询 relay 领取/重试/死信状态
-- PAYLOAD 事务内写入完整快照；ID 模式事务内写 {}，relay 投递前补全后再发 Kafka
-- 依赖：002-bus-aggregate-version.sql 的写入流程（先执行 002 再启用本表的写入）
-- 字符集与排序规则：utf8mb4 / utf8mb4_general_ci（MySQL 5.7.8+ 与 8.x 通用；5.7 无 utf8mb4_0900_ai_ci）
-- 行格式显式 ROW_FORMAT=DYNAMIC；5.7 下超过 767 字节的索引（如通知表唯一键）依赖 5.7.7+ 默认 innodb_large_prefix=ON，关闭该参数的旧实例需先开启再执行脚本
-- 回滚（需运维授权且确认无在途消息）：DROP TABLE `bus_outbox`;
-- ============================================================================

CREATE TABLE IF NOT EXISTS `bus_outbox` (
  `id` bigint NOT NULL COMMENT '雪花主键，事务内生成；同时作为 eventId 数值来源',
  `event_id` varchar(64) NOT NULL COMMENT '事件稳定身份；重发与死信重放保持不变',

  `tenant_id` bigint NOT NULL COMMENT '租户ID',
  `domain` varchar(32) NOT NULL COMMENT '数据域',
  `aggregate_id` bigint NOT NULL COMMENT '聚合主键，同时作为 Kafka 消息 key',
  `aggregate_version` bigint NOT NULL DEFAULT 0 COMMENT '该聚合事务内递增版本；同聚合有序与消费端乱序检测',
  `shard` int NOT NULL DEFAULT 0 COMMENT '分片号 = floorMod(aggregate_id, shardCount)',

  `op` varchar(16) NOT NULL COMMENT 'CREATE / UPDATE / DELETE / SNAPSHOT',
  `source` varchar(16) NOT NULL COMMENT 'CHANGE / REPUBLISH',
  `payload_json` json NOT NULL COMMENT 'PAYLOAD：事务内完整快照。ID 模式事务内写 {}，relay 投递前回查完整行后再发 Kafka',
  `schema_version` int NOT NULL DEFAULT 2 COMMENT 'outbox 模式版本：PAYLOAD=2；ID=3 表示待回查。Kafka 信封固定为 2',
  `trace_id` varchar(64) DEFAULT NULL COMMENT '事务内从 MDC 捕获；relay 不得重新取值',
  `producer` varchar(128) DEFAULT NULL COMMENT '生产者服务名',

  `status` tinyint NOT NULL DEFAULT 0 COMMENT '0=PENDING 1=SENT 2=MERGED(保留兼容、不写入) 3=DEAD 4=INFLIGHT 5=RETRY',
  `attempts` int NOT NULL DEFAULT 0 COMMENT '已投递尝试次数',
  `next_attempt_at` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '下次可领取时间；RETRY 行到期才可见，毒消息不阻塞队列头',
  `claim_token` varchar(64) DEFAULT NULL COMMENT '领取令牌；租约回收时校验，防止误回收新领取者',
  `lease_until` datetime(3) DEFAULT NULL COMMENT 'INFLIGHT 租约到期时间（按数据库 NOW(3) 计算）',
  `sent_time` datetime(3) DEFAULT NULL COMMENT 'Kafka 确认成功时间',
  `last_error` varchar(512) DEFAULT NULL COMMENT '最近失败原因摘要',

  `is_deleted` tinyint(1) NOT NULL DEFAULT 0 COMMENT '逻辑删除；窗口外物理清理需运维授权',
  `created_by` bigint DEFAULT NULL COMMENT '创建人',
  `created_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间；outbox lag = NOW(3) - MIN(created_time)',
  `updated_by` bigint DEFAULT NULL COMMENT '更新人',
  `updated_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',

  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_event_id` (`event_id`) COMMENT '事件身份唯一；保证重发/重放不产生新 eventId',
  UNIQUE KEY `uk_aggregate_version` (`domain`, `aggregate_id`, `aggregate_version`) COMMENT '同聚合版本唯一；配合消费端乱序检测',
  KEY `idx_claim` (`domain`, `shard`, `status`, `next_attempt_at`, `is_deleted`) COMMENT '索引：relay 按域和分片领取待投递行（等价部分索引）',
  KEY `idx_aggregate_open` (`domain`, `aggregate_id`, `status`, `is_deleted`, `aggregate_version`) COMMENT '索引：领取时判断同聚合是否存在更小未完成版本',
  KEY `idx_lease` (`status`, `lease_until`) COMMENT '索引：扫描过期 INFLIGHT 租约',
  KEY `idx_lag` (`status`, `created_time`) COMMENT '索引：outbox lag 指标（最老未投递事件年龄）',
  KEY `idx_cleanup` (`is_deleted`, `created_time`) COMMENT '索引：保留窗口外小批量清理'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci ROW_FORMAT=DYNAMIC COMMENT='总线 outbox：事务内登记事件 + 轮询 relay 队列';
