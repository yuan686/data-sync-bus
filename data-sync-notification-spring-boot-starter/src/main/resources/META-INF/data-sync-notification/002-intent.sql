-- 作者：yuan686
-- ============================================================================
-- bus_notification_intent：通知意图（事务外发送、租约领取、重试与人工处置）
-- 用途：处理器在业务事务内登记动作，提交后由独立执行器领取并调用 NotificationSender 发送
-- status：PENDING / SENDING / RETRY_WAIT / SENT / FAILED / UNKNOWN / CANCELLED / RESOLVED
-- 顺序：同 (subscriber, channel, ordering_key) 的已提交意图按 id 串行，前序未终态时阻塞后序
-- 字符集与排序规则：utf8mb4 / utf8mb4_general_ci（MySQL 5.7.8+ 与 8.x 通用；5.7 无 utf8mb4_0900_ai_ci）
-- 行格式显式 ROW_FORMAT=DYNAMIC；5.7 下超过 767 字节的索引（如通知表唯一键）依赖 5.7.7+ 默认 innodb_large_prefix=ON，关闭该参数的旧实例需先开启再执行脚本
-- 回滚（需运维授权且确认无在途发送）：DROP TABLE `bus_notification_intent`;
-- ============================================================================

CREATE TABLE IF NOT EXISTS bus_notification_intent (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT COMMENT '自增主键；同排序键按此值定序',
    intent_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '稳定意图 ID（UUID）；人工处置句柄，同时作为传给渠道的幂等键',
    subscriber VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '稳定订阅名',
    domain VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT '业务数据域',
    event_id VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT '来源事件 event_id',
    action_key VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT '动作在事件内的唯一键，大小写敏感',
    channel VARCHAR(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL COMMENT '通知渠道名，对应 NotificationSender.channel()',
    ordering_key VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NULL COMMENT '排序键；为空表示独立发送，非空时同订阅/渠道/键按 id 串行执行',
    payload_json JSON NOT NULL COMMENT '发送内容 JSON；由对应渠道适配器解释，勿写入渠道密钥',
    status VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL COMMENT '意图状态：PENDING/SENDING/RETRY_WAIT/SENT/FAILED/UNKNOWN/CANCELLED/RESOLVED',
    attempts INT UNSIGNED NOT NULL DEFAULT 0 COMMENT '已尝试发送次数',
    next_attempt_time DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '下次可领取时间；RETRY_WAIT 到期后才可见',
    claim_token CHAR(36) CHARACTER SET ascii COLLATE ascii_bin NULL COMMENT '领取令牌（UUID）；发送结果回写与租约回收校验，防止误写新领取者',
    lease_until DATETIME(3) NULL COMMENT 'SENDING 租约到期时间（按数据库 NOW(3) 计算），到期由其他实例回收',
    result_message VARCHAR(500) NULL COMMENT '最近发送结果或失败原因摘要；不得写入渠道密钥等敏感信息',
    receipt VARCHAR(255) NULL COMMENT '外部渠道成功受理回执；仅 SENT 状态写入',
    created_time DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '意图登记时间',
    updated_time DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) COMMENT '状态更新时间',
    sent_time DATETIME(3) NULL COMMENT '渠道明确受理时间',

    is_deleted TINYINT(1) NOT NULL DEFAULT 0 COMMENT '逻辑删除',
    created_by BIGINT DEFAULT NULL COMMENT '创建人',
    updated_by BIGINT DEFAULT NULL COMMENT '更新人',
    PRIMARY KEY (id),
    UNIQUE KEY uk_bus_notification_intent_id (intent_id) COMMENT '意图 ID 唯一；人工处置与幂等键查询',
    UNIQUE KEY uk_bus_notification_action (subscriber, domain, event_id, action_key) COMMENT '同一事件内动作 key 唯一；重复投递不产生重复意图',
    KEY idx_bus_notification_claim (status, next_attempt_time, id) COMMENT '索引：执行器按状态与下次尝试时间领取到期意图',
    KEY idx_bus_notification_order (subscriber, channel, ordering_key, id) COMMENT '索引：按订阅/渠道/排序键反连接检查前序未完成意图'
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_general_ci ROW_FORMAT=DYNAMIC COMMENT='可靠通知意图表：事务外发送、租约领取、重试与人工处置';
