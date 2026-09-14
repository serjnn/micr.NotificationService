package com.serjnn.NotificationService.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "app.notification")
public record AppNotificationProperties(
        long dedupTtlMinutes
) {
}
