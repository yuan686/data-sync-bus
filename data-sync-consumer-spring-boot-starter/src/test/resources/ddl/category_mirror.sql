-- 作者：yuan686
-- 测试用镜像表；注释里的 CREATE TABLE 不应被解析
CREATE TABLE `category_mirror` (
  `category_id` bigint NOT NULL COMMENT '主键（总线消息键）; 不改',
  `tenant_id` bigint NOT NULL COMMENT '租户ID',
  `name` varchar(64) DEFAULT NULL COMMENT '名称',

  PRIMARY KEY (`category_id`),
  KEY `idx_tenant` (`tenant_id`, `category_id`)
) COMMENT='分类镜像表';
