-- 作者：yuan686
-- ============================================================================
-- bus_notification_inbox：通知收件箱（事件受理去重）
-- 用途：业务事务内按 (subscriber, domain, event_id) 抢占唯一键，确保同一订阅对同一事件只执行一次处理器
-- 注意：记录不默认过期，保留范围须覆盖 Kafka 保留期、人工重置位点与灾备恢复范围
-- 字符集与排序规则：utf8mb4 / utf8mb4_general_ci（MySQL 5.7.8+ 与 8.x 通用；5.7 无 utf8mb4_0900_ai_ci）
-- 行格式显式 ROW_FORMAT=DYNAMIC；5.7 下超过 767 字节的索引（如通知表唯一键）依赖 5.7.7+ 默认 innodb_large_prefix=ON，关闭该参数的旧实例需先开启再执行脚本
-- 回滚（需运维授权且确认无在途消费）：DROP TABLE `bus_notification_inbox`;
-- ============================================================================

CREATE TABLE IF NOT EXISTS bus_notification_inbox (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '自增主键',
    subscriber VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '稳定订阅名；升级、换实例与改 topic 均须保持不变',
    domain VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT '业务数据域',
    event_id VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT '总线事件稳定身份；重发与重放保持不变',
    handled_time DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '事件受理时间（数据库时钟）',

    is_deleted TINYINT(1) NOT NULL DEFAULT 0 COMMENT '逻辑删除',
    created_by BIGINT DEFAULT NULL COMMENT '创建人',
    created_time DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '创建时间',
    updated_by BIGINT DEFAULT NULL COMMENT '更新人',
    updated_time DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3) COMMENT '更新时间',
    PRIMARY KEY (id),
    UNIQUE KEY uk_bus_notification_inbox_event (subscriber, domain, event_id) COMMENT '事件身份唯一；抢占成功即受理，冲突则跳过处理器'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci ROW_FORMAT=DYNAMIC COMMENT='可靠通知收件箱：事务内按订阅与事件去重，防止重复进入处理器';
