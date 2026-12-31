-- 作者：yuan686
-- ============================================================================
-- bus_aggregate_version：同聚合事务内版本计数器
-- 用途：写 outbox 前按主键升序占位并持有行写锁（ON DUPLICATE KEY UPDATE），再 version = version + 1
-- 回滚（需运维授权）：DROP TABLE `bus_aggregate_version`;
-- ============================================================================

CREATE TABLE IF NOT EXISTS `bus_aggregate_version` (
  `id` bigint NOT NULL COMMENT '雪花主键',
  `domain` varchar(32) NOT NULL COMMENT '数据域',
  `aggregate_id` bigint NOT NULL COMMENT '聚合主键',
  `version` bigint NOT NULL DEFAULT 0 COMMENT '当前版本；每次事务内变更 +1，严格单调',

  `is_deleted` tinyint(1) NOT NULL DEFAULT 0 COMMENT '逻辑删除',
  `created_by` bigint DEFAULT NULL COMMENT '创建人',
  `created_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
  `updated_by` bigint DEFAULT NULL COMMENT '更新人',
  `updated_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',

  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_domain_aggregate` (`domain`, `aggregate_id`) COMMENT '同聚合一行；ON DUPLICATE KEY UPDATE 依赖此唯一键',
  KEY `idx_cleanup` (`is_deleted`, `created_time`) COMMENT '索引：逻辑删后小批量清理'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci ROW_FORMAT=DYNAMIC COMMENT='总线聚合版本计数器：同聚合有序与消费端乱序检测';
