-- 作者：yuan686
-- ============================================================================
-- mirror_example_product_detail：示例商品详情镜像表（消费端目标表）
-- 用途：消费 example_product_detail 事件并按 aggregate_version 防乱序覆盖
-- 字符集与排序规则：utf8mb4 / utf8mb4_general_ci（MySQL 5.7.8+ 与 8.x 通用；5.7 无 utf8mb4_0900_ai_ci）
-- 行格式显式 ROW_FORMAT=DYNAMIC；5.7 下超过 767 字节的索引（如通知表唯一键）依赖 5.7.7+ 默认 innodb_large_prefix=ON，关闭该参数的旧实例需先开启再执行脚本
-- ============================================================================

CREATE TABLE IF NOT EXISTS `mirror_example_product_detail` (
  `detail_id` bigint NOT NULL COMMENT '详情ID',
  `tenant_id` bigint NOT NULL COMMENT '租户ID',
  `product_id` bigint DEFAULT NULL COMMENT '商品ID',
  `title` varchar(128) DEFAULT NULL COMMENT '详情标题',
  `content` text COMMENT '详情正文',
  `changed_at` datetime(3) DEFAULT NULL COMMENT '业务修改时间',
  `is_deleted` tinyint(1) NOT NULL DEFAULT 0 COMMENT '逻辑删除',
  `occurred_at` datetime(3) DEFAULT NULL COMMENT '事件时间',
  `aggregate_version` bigint DEFAULT NULL COMMENT '聚合版本；仅当消息版本不小于已存版本时覆盖',
  `synced_time` datetime(3) DEFAULT NULL COMMENT '同步时间',
  `created_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
  `updated_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',
  PRIMARY KEY (`detail_id`),
  KEY `idx_tenant` (`tenant_id`, `is_deleted`) COMMENT '索引：按租户与逻辑删除状态统计详情镜像',
  KEY `idx_tenant_list` (`tenant_id`, `is_deleted`, `detail_id`) COMMENT '索引：按租户分页查询商品详情镜像'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci ROW_FORMAT=DYNAMIC COMMENT='商品详情镜像表';
