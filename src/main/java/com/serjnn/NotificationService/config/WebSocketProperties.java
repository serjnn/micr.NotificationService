package com.serjnn.NotificationService.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "websocket")
public class WebSocketProperties {
    private String endpoint = "/ws";
    private String brokerPrefix = "/topic";
    private String appDestinationPrefix = "/app";
    private String clientTopicPrefix = "/topic/client/";
}
