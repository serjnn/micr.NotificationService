package com.serjnn.NotificationService.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "spring.kafka")
public record KafkaConfigProperties(
        String bootstrapServers,
        Consumer consumer,
        Topic topic,
        String trustedPackages
) {
    public record Consumer(
            String groupId,
            String autoOffsetReset,
            Boolean enableAutoCommit,
            Integer autoCommitInterval,
            String valueDefaultType
    ) {
    }

    public record Topic(
            String discount
    ) {
    }
}
