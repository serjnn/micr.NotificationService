package com.serjnn.NotificationService.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "websocket")
public record WebSocketProperties(
        String endpoint,
        String brokerPrefix,
        String appDestinationPrefix,
        String clientTopicPrefix
) {
}
