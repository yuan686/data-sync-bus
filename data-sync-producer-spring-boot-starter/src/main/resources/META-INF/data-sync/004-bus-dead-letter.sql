-- 作者：yuan686
-- ============================================================================
-- bus_dead_letter：不可重试 / 重试超限事件的死信表
-- 有界重试超限或不可重试错误进入本表，保留原 event_id 供人工重放
-- 回滚（需运维授权）：DROP TABLE `bus_dead_letter`;
-- ============================================================================

CREATE TABLE IF NOT EXISTS `bus_dead_letter` (
  `id` bigint NOT NULL COMMENT '雪花主键（死信行自身主键）',
  `event_id` varchar(64) NOT NULL COMMENT '原事件 event_id；人工重放必须复用此值',
  `domain` varchar(32) NOT NULL COMMENT '数据域',
  `tenant_id` bigint NOT NULL COMMENT '租户ID',
  `aggregate_id` bigint NOT NULL COMMENT '聚合主键',
  `aggregate_version` bigint DEFAULT NULL COMMENT '原事件版本',
  `op` varchar(16) DEFAULT NULL COMMENT '原操作类型',
  `source` varchar(16) DEFAULT NULL COMMENT '原来源',
  `payload_json` json DEFAULT NULL COMMENT '进入死信时 outbox 行上的 payload。ID 模式回查失败时可能仍为 {}；回查成功后的发送失败则为完整快照',
  `schema_version` int DEFAULT NULL COMMENT '进入死信时的 outbox 模式版本：PAYLOAD=2；ID 模式行保持 3，即使内存中已回查。Kafka 信封固定为 2',
  `trace_id` varchar(64) DEFAULT NULL COMMENT '原链路标识',
  `shard` int DEFAULT NULL COMMENT '原分片号',
  `attempts` int NOT NULL DEFAULT 0 COMMENT '死信前的尝试次数',
  `fail_reason` varchar(512) NOT NULL COMMENT '失败原因摘要（不可重试 / 超限）',
  `replay_status` tinyint NOT NULL DEFAULT 0 COMMENT '0=待重放 1=已重放；非 0 视为已处理，重放接口返回 false',
  `replayed_time` datetime(3) DEFAULT NULL COMMENT '重放时间',

  `is_deleted` tinyint(1) NOT NULL DEFAULT 0 COMMENT '逻辑删除；窗口外物理清理需运维授权',
  `created_by` bigint DEFAULT NULL COMMENT '创建人',
  `created_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '进入死信时间',
  `updated_by` bigint DEFAULT NULL COMMENT '更新人',
  `updated_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',

  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_domain_event` (`domain`, `event_id`) COMMENT '同一事件只允许一条死信；重放不产生新事件身份',
  KEY `idx_replay_status` (`replay_status`, `created_time`) COMMENT '索引：按状态与时间列出待重放死信',
  KEY `idx_cleanup` (`is_deleted`, `created_time`) COMMENT '索引：死信保留窗口外小批量清理'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci ROW_FORMAT=DYNAMIC COMMENT='总线死信表：不可重试/超限事件，保留原 event_id 与当时的 payload';
