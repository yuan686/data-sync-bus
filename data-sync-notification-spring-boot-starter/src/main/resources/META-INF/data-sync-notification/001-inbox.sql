CREATE TABLE IF NOT EXISTS bus_notification_inbox (
    id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    subscriber VARCHAR(96) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    domain VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    event_id VARCHAR(128) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin NOT NULL,
    handled_time DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_bus_notification_inbox_event (subscriber, domain, event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
