CREATE TABLE IF NOT EXISTS `mirror_example_product_detail` (
  `detail_id` bigint NOT NULL COMMENT '详情ID',
  `tenant_id` bigint NOT NULL COMMENT '租户ID',
  `product_id` bigint DEFAULT NULL COMMENT '商品ID',
  `title` varchar(128) DEFAULT NULL COMMENT '详情标题',
  `content` text COMMENT '详情正文',
  `changed_at` datetime(3) DEFAULT NULL COMMENT '业务修改时间',
  `is_deleted` tinyint(1) NOT NULL DEFAULT 0 COMMENT '逻辑删除',
  `occurred_at` datetime(3) DEFAULT NULL COMMENT '事件时间',
  `aggregate_version` bigint DEFAULT NULL COMMENT '聚合版本',
  `synced_time` datetime(3) DEFAULT NULL COMMENT '同步时间',
  `created_by` bigint DEFAULT NULL COMMENT '创建人',
  `created_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
  `updated_by` bigint DEFAULT NULL COMMENT '更新人',
  `updated_time` datetime(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',
  PRIMARY KEY (`detail_id`),
  KEY `idx_tenant` (`tenant_id`, `is_deleted`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='商品详情镜像表';
