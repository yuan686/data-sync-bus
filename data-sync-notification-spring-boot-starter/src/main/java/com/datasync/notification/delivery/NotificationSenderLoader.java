package com.datasync.notification.delivery;

import java.util.ArrayList;
import java.util.List;
import java.util.ServiceLoader;

/**
 * 通过标准 Java SPI（{@code META-INF/services/com.datasync.notification.delivery.NotificationSender}）
 * 发现通知渠道适配器，用于不依赖 Spring 装配的场景。
 *
 * <p>Spring Bean 与 SPI 实现可并存：渠道名重复时 Spring Bean 优先，SPI 实现只在渠道未注册时生效。
 * SPI 实现需自带配置（无依赖注入），适合轻量适配器或框架外扩展。</p>
 *
 * @author yuan686
 */
public final class NotificationSenderLoader {

    private NotificationSenderLoader() {
    }

    /** @return SPI 注册的全部 {@link NotificationSender}，顺序为发现顺序；未注册时为空列表 */
    public static List<NotificationSender> load() {
        List<NotificationSender> found = new ArrayList<>();
        for (NotificationSender sender : ServiceLoader.load(NotificationSender.class)) {
            found.add(sender);
        }
        return found;
    }
}
