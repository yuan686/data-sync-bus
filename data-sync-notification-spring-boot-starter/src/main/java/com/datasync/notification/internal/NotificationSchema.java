package com.datasync.notification.internal;

import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

import javax.sql.DataSource;

/**
 * 可选通知表的幂等初始化。只建缺失的表，不修改已有表结构。
 */
public final class NotificationSchema {

    private NotificationSchema() {
    }

    public static void update(DataSource dataSource, boolean inbox, boolean intent) {
        if (inbox) {
            execute(dataSource, "META-INF/data-sync-notification/001-inbox.sql");
        }
        if (intent) {
            execute(dataSource, "META-INF/data-sync-notification/002-intent.sql");
        }
    }

    private static void execute(DataSource dataSource, String script) {
        ResourceDatabasePopulator populator = new ResourceDatabasePopulator(new ClassPathResource(script));
        populator.setSqlScriptEncoding("UTF-8");
        populator.execute(dataSource);
    }
}
