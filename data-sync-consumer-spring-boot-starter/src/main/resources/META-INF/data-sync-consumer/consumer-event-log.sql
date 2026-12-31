-- 作者：yuan686
-- ============================================================================
-- bus_consumer_event_log：消费端事件留痕，每条投递一行
-- 与镜像写入同事务执行；event_id 主键 + INSERT IGNORE 保证重投幂等
-- 与镜像表差异：镜像只保留每个聚合的最新态，本表完整记录每条消息、不覆盖不删除
-- 依赖：随 data-sync.consumer.event-log.enabled=true 自动创建
-- 字符集与排序规则：utf8mb4 / utf8mb4_general_ci（MySQL 5.7.8+ 与 8.x 通用；5.7 无 utf8mb4_0900_ai_ci）
-- 行格式显式 ROW_FORMAT=DYNAMIC；5.7 下超过 767 字节的索引（如通知表唯一键）依赖 5.7.7+ 默认 innodb_large_prefix=ON，关闭该参数的旧实例需先开启再执行脚本
-- 回滚（需运维授权且确认留痕已归档）：DROP TABLE `bus_consumer_event_log`;
-- ============================================================================

CREATE TABLE IF NOT EXISTS `bus_consumer_event_log` (
  `event_id` varchar(128) NOT NULL COMMENT '事件稳定身份（outbox 主键）；重投与重放幂等键',

  `tenant_id` bigint NOT NULL COMMENT '租户ID',
  `domain` varchar(64) NOT NULL COMMENT '数据域',
  `aggregate_id` bigint NOT NULL COMMENT '聚合主键',
  `aggregate_version` bigint NOT NULL COMMENT '该聚合事务内递增版本',
  `op` varchar(16) NOT NULL COMMENT 'CREATE / UPDATE / DELETE / SNAPSHOT',
  `source` varchar(16) DEFAULT NULL COMMENT 'CHANGE / REPUBLISH',
  `is_deleted` tinyint NOT NULL DEFAULT 0 COMMENT '快照逻辑删除标记',
  `payload_json` longtext COMMENT '完整业务快照 JSON（上限 4GB，避免超长快照截断）；DELETE 空快照为 {}',
  `schema_version` int DEFAULT NULL COMMENT '信封线协议版本；旧消息可能为空',
  `trace_id` varchar(64) DEFAULT NULL COMMENT '生产端从 MDC 捕获的链路 ID',

  `topic` varchar(128) NOT NULL COMMENT '来源 topic',
  `kafka_partition` int NOT NULL COMMENT '来源分区号',
  `kafka_offset` bigint NOT NULL COMMENT '来源位点',
  `received_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '消费端写入留痕时间',

  PRIMARY KEY (`event_id`),
  KEY `idx_domain_aggregate` (`domain`, `aggregate_id`, `aggregate_version`) COMMENT '按聚合查事件历史',
  KEY `idx_received_time` (`received_time`) COMMENT '按落库时间排查与归档'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci ROW_FORMAT=DYNAMIC COMMENT='消费端事件留痕：每条投递一行，与镜像写入同事务，不覆盖不删除';
