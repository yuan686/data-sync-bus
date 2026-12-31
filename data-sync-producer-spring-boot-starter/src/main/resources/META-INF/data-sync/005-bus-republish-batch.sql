-- 作者：yuan686
-- ============================================================================
-- bus_republish_batch：分块增量回填批次、游标与进度
-- status：0=WAITING 1=RUNNING 2=PAUSED 3=DONE 4=FAILED
-- 回滚（需运维授权）：DROP TABLE `bus_republish_batch`;
-- ============================================================================

CREATE TABLE IF NOT EXISTS `bus_republish_batch` (
  `id` bigint NOT NULL COMMENT '雪花主键',
  `domain` varchar(32) NOT NULL COMMENT '数据域',
  `trigger_type` varchar(16) NOT NULL COMMENT 'SCHEDULED / MANUAL',
  `tenant_id` bigint DEFAULT NULL COMMENT '手动重发的租户；定期重发为空',
  `scope_json` json DEFAULT NULL COMMENT '范围限定主键列表，为空表示该租户全部范围',
  `snapshot_id` varchar(64) DEFAULT NULL COMMENT '建批时生成的批次标识，当前回填执行不依赖此字段',
  `night_only` tinyint(1) NOT NULL DEFAULT 1 COMMENT '是否仅夜间窗口执行',
  `status` tinyint NOT NULL DEFAULT 0 COMMENT '0=WAITING 1=RUNNING 2=PAUSED 3=DONE 4=FAILED',

  `watermark_start` datetime(3) DEFAULT NULL COMMENT '回填开始时间；本进程用它判断实时变更是否覆盖回填快照',
  `cursor_tenant_id` bigint DEFAULT NULL COMMENT '回填游标：当前租户',
  `cursor_scope_id` bigint DEFAULT NULL COMMENT '回填游标：当前范围',
  `cursor_aggregate_id` bigint DEFAULT NULL COMMENT '回填游标：范围内已写到的最大聚合主键',

  `total_count` bigint DEFAULT NULL COMMENT '预计行数（建批时估算，仅进度展示）',
  `written_count` bigint NOT NULL DEFAULT 0 COMMENT '已写入行数（异步更新）',
  `fail_count` int NOT NULL DEFAULT 0 COMMENT '连续失败次数',
  `last_error` varchar(512) DEFAULT NULL COMMENT '最近失败原因摘要',
  `started_time` datetime(3) DEFAULT NULL COMMENT '开始时间',
  `finished_time` datetime(3) DEFAULT NULL COMMENT '完成时间',

  `is_deleted` tinyint(1) NOT NULL DEFAULT 0 COMMENT '逻辑删除；窗口外物理清理需运维授权',
  `created_by` bigint DEFAULT NULL COMMENT '创建人',
  `created_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '建批时间',
  `updated_by` bigint DEFAULT NULL COMMENT '更新人',
  `updated_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',

  PRIMARY KEY (`id`),
  KEY `idx_status` (`domain`, `status`) COMMENT '索引：按域与状态挑选可执行批次',
  KEY `idx_cleanup` (`is_deleted`, `finished_time`) COMMENT '索引：完成批次保留窗口外小批量清理'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci ROW_FORMAT=DYNAMIC COMMENT='总线回填批次：分块快照 watermark 游标与进度';
