package com.serjnn.NotificationService.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "spring.kafka")
public class KafkaConfigProperties {

    private String bootstrapServers = "localhost:9092";
    private Consumer consumer = new Consumer();
    private Topic topic = new Topic();
    private String trustedPackages = "*";

    @Data
    public static class Consumer {
        private String groupId = "notification_group";
        private String autoOffsetReset = "earliest";
        private Boolean enableAutoCommit = false;
        private Integer autoCommitInterval = 100;
        private String valueDefaultType = "com.serjnn.NotificationService.dtos.DiscountNotification";
    }

    @Data
    public static class Topic {
        private String discount = "discountNotifTopic";
    }
}
