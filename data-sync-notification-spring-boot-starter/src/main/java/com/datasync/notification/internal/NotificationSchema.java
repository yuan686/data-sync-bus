package com.datasync.notification.internal;

import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

import javax.sql.DataSource;

/**
 * 可选通知表的幂等初始化。只建缺失的表，不修改已有表结构。
 */
public final class NotificationSchema {

    private static final String INBOX_SCRIPT = "META-INF/data-sync-notification/001-inbox.sql";
    private static final String INTENT_SCRIPT = "META-INF/data-sync-notification/002-intent.sql";
    private static final String SCRIPT_ENCODING = "UTF-8";

    private NotificationSchema() {
    }

    /**
     * 按开关初始化或补齐通知收件箱与通知意图表结构
     * @param dataSource 业务数据源
     * @param inbox 是否初始化收件箱表
     * @param intent 是否初始化通知意图表
     */
    public static void update(DataSource dataSource, boolean inbox, boolean intent) {
        if (inbox) {
            execute(dataSource, INBOX_SCRIPT);
        }
        if (intent) {
            execute(dataSource, INTENT_SCRIPT);
        }
    }

    private static void execute(DataSource dataSource, String script) {
        ResourceDatabasePopulator populator = new ResourceDatabasePopulator(new ClassPathResource(script));
        populator.setSqlScriptEncoding(SCRIPT_ENCODING);
        populator.execute(dataSource);
    }
}
