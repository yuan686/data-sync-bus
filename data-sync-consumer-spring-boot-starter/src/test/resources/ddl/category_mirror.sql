-- 作者：yuan686
-- 测试用镜像表；注释里的 CREATE TABLE 不应被解析
-- ============================================================================
-- category_mirror：消费端镜像初始化/补齐测试用表
-- 用途：验证缺表创建、缺列与缺索引补齐及脚本表名校验
-- ============================================================================
CREATE TABLE `category_mirror` (
  `category_id` bigint NOT NULL COMMENT '主键（总线消息键）; 不改',
  `tenant_id` bigint NOT NULL COMMENT '租户ID',
  `name` varchar(64) DEFAULT NULL COMMENT '名称',

  PRIMARY KEY (`category_id`),
  KEY `idx_tenant` (`tenant_id`, `category_id`) COMMENT '索引：按租户查询分类镜像'
) COMMENT='分类镜像表';
