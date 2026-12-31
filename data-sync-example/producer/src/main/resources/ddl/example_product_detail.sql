-- 作者：yuan686
-- ============================================================================
-- example_product_detail：示例商品详情表（生产端业务表）
-- 用途：演示 ID 模式，事务内只登记主键，relay 投递前回查完整行快照
-- 字符集与排序规则：utf8mb4 / utf8mb4_general_ci（MySQL 5.7.8+ 与 8.x 通用；5.7 无 utf8mb4_0900_ai_ci）
-- 行格式显式 ROW_FORMAT=DYNAMIC；5.7 下超过 767 字节的索引（如通知表唯一键）依赖 5.7.7+ 默认 innodb_large_prefix=ON，关闭该参数的旧实例需先开启再执行脚本
-- ============================================================================

CREATE TABLE IF NOT EXISTS `example_product_detail` (
  `id` bigint NOT NULL COMMENT '详情ID',
  `tenant_id` bigint NOT NULL COMMENT '租户ID',
  `product_id` bigint NOT NULL COMMENT '商品ID',
  `title` varchar(128) DEFAULT NULL COMMENT '详情标题',
  `content` text COMMENT '详情正文。本域走 ID 模式：事务内只登记主键，Kafka 仍投递完整快照',
  `changed_at` datetime(3) DEFAULT CURRENT_TIMESTAMP(3) COMMENT '业务修改时间',
  `is_deleted` tinyint NOT NULL DEFAULT 0 COMMENT '逻辑删除',
  `created_by` bigint DEFAULT NULL COMMENT '创建人',
  `created_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
  `updated_by` bigint DEFAULT NULL COMMENT '更新人',
  `updated_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',
  PRIMARY KEY (`id`),
  KEY `idx_tenant_product` (`tenant_id`, `product_id`) COMMENT '索引：按租户与商品查询详情',
  KEY `idx_tenant_deleted` (`tenant_id`, `is_deleted`, `id`) COMMENT '索引：按租户与逻辑删除状态查询详情'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci ROW_FORMAT=DYNAMIC COMMENT='示例商品详情表';
