package com.serjnn.NotificationService.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "app.notification")
public class AppNotificationProperties {
    private long dedupTtlMinutes = 60;
}
